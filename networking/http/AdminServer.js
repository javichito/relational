import http from 'node:http';
import { getLogger } from '../../utils/Logger.js';
import { getMetricsRegistry } from '../../utils/MetricsRegistry.js';
import { getSessionRegistry } from '../../execution-engine/SessionRegistry.js';

/**
 * Lightweight HTTP observability server exposing `/healthz` (liveness),
 * `/readyz` (readiness), and `/metrics` (Prometheus text exposition format 0.0.4).
 */
export class AdminServer {
    /**
     * @param {Object} [options={}]
     * @param {number} [options.port=0] - Listening HTTP port (`0` allocates an ephemeral port)
     * @param {string} [options.host='127.0.0.1'] - Bind address
     * @param {import('../../execution-engine/DatabaseManager.js').DatabaseManager|null} [options.databaseManager=null] - DatabaseManager for storage/lock gauges
     * @param {import('../../execution-engine/SessionRegistry.js').SessionRegistry} [options.sessionRegistry] - SessionRegistry for connection gauges
     * @param {import('../../utils/MetricsRegistry.js').MetricsRegistry} [options.metricsRegistry] - MetricsRegistry instance
     * @param {import('../../utils/Logger.js').Logger} [options.logger] - Logger instance
     */
    constructor({
        port = 0,
        host = '127.0.0.1',
        databaseManager = null,
        sessionRegistry = getSessionRegistry(),
        metricsRegistry = getMetricsRegistry(),
        logger = getLogger().child({ component: 'admin' }),
        requestTimeoutMs = 30_000,
        headersTimeoutMs = 10_000,
        keepAliveTimeoutMs = 5_000
    } = {}) {
        this.port = port;
        this.host = host;
        this.databaseManager = databaseManager;
        this.sessionRegistry = sessionRegistry;
        this.metricsRegistry = metricsRegistry;
        this.logger = logger;
        this.requestTimeoutMs = requestTimeoutMs;
        this.headersTimeoutMs = headersTimeoutMs;
        this.keepAliveTimeoutMs = keepAliveTimeoutMs;
        this.ready = false;
        this.shuttingDown = false;
        this.server = null;
    }

    /**
     * Marks whether the database engine has finished recovery and is ready for client traffic.
     * @param {boolean} isReady - Readiness flag
     */
    setReady(isReady) {
        this.ready = Boolean(isReady);
    }

    /**
     * Transitions `/readyz` into returning 503 during graceful shutdown draining.
     */
    beginShutdown() {
        this.ready = false;
        this.shuttingDown = true;
    }

    /**
     * Handles an incoming HTTP request across `/healthz`, `/readyz`, and `/metrics`.
     * @param {http.IncomingMessage} req - HTTP request
     * @param {http.ServerResponse} res - HTTP response
     * @private
     */
    _handleRequest(req, res) {
        const pathname = (req.url || '/').split('?')[0];
        if (req.method !== 'GET') {
            res.writeHead(405, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify({ error: 'method not allowed' }));
            return;
        }

        if (pathname === '/healthz') {
            res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify({
                status: 'ok',
                pid: process.pid,
                uptime_seconds: Number(process.uptime().toFixed(3))
            }));
            return;
        }

        if (pathname === '/readyz') {
            const dbOpen = !this.databaseManager || this.databaseManager.databases.size > 0;
            if (this.ready && !this.shuttingDown && dbOpen) {
                const databases = this.databaseManager ? this.databaseManager.listDatabases() : [];
                const replMgr = this.databaseManager?.replicationManager;
                const payload = {
                    status: 'ready',
                    databases,
                    ...(replMgr ? { role: replMgr.role, timeline: replMgr.getTimeline() } : {})
                };
                res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
                res.end(JSON.stringify(payload));
                return;
            }
            const reason = this.shuttingDown ? 'shutting_down' : 'initializing';
            res.writeHead(503, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify({ status: 'not_ready', reason }));
            return;
        }

        if (pathname === '/metrics') {
            const body = this.metricsRegistry.renderPrometheus({
                databaseManager: this.databaseManager,
                sessionRegistry: this.sessionRegistry
            });
            res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4; charset=utf-8' });
            res.end(body);
            return;
        }

        res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ error: 'not found' }));
    }

    /**
     * Starts listening for HTTP health/metrics probes and begins monitoring event-loop lag.
     * @returns {Promise<{ port: number, host: string }>}
     */
    async start() {
        if (this.server) {
            const addr = this.server.address();
            return { port: addr.port, host: addr.address };
        }
        this.metricsRegistry.startEventLoopMonitor();
        this.server = http.createServer((req, res) => this._handleRequest(req, res));
        this.server.requestTimeout = this.requestTimeoutMs;
        this.server.headersTimeout = this.headersTimeoutMs;
        this.server.keepAliveTimeout = this.keepAliveTimeoutMs;

        return new Promise((resolve, reject) => {
            const onErr = (err) => {
                this.server.off('listening', onListening);
                reject(err);
            };
            const onListening = () => {
                this.server.off('error', onErr);
                const addr = this.server.address();
                this.logger.info('HTTP observability server listening', {
                    host: addr.address,
                    port: addr.port
                });
                resolve({ port: addr.port, host: addr.address });
            };
            this.server.once('error', onErr);
            this.server.once('listening', onListening);
            this.server.listen(this.port, this.host);
        });
    }

    /**
     * Stops monitoring event-loop lag and closes the HTTP server, forcefully closing
     * keep-alive sockets (e.g. Prometheus scrapers) so shutdown never stalls.
     * @returns {Promise<void>}
     */
    async close() {
        this.metricsRegistry.stopEventLoopMonitor();
        if (!this.server) {
            return;
        }
        const srv = this.server;
        this.server = null;
        await new Promise((resolve) => {
            srv.close(() => resolve());
            // Terminate keep-alive sockets immediately so Prometheus scrapers cannot block shutdown
            srv.closeIdleConnections?.();
            srv.closeAllConnections?.();
        });
    }
}
