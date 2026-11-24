import net from 'net';
import tls from 'node:tls';
import { ProtocolHandler } from './ProtocolHandler.js';
import { QueryProxy, isPgWireDebugEnabled } from './QueryProxy.js';
import { Authenticator } from './Authenticator.js';
import { parseSocketTimeoutMs } from '../../utils/config.js';
import { cleanupSession } from '../../execution-engine/index.js';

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
     */
    constructor(port = 5432, host = '127.0.0.1', socketTimeoutMs = 0, authConfig = {}, tlsConfig = null) {
        this.port = port;
        this.host = host;
        this.socketTimeoutMs = parseSocketTimeoutMs(socketTimeoutMs, 0);
        this.server = null;

        const authMethod = authConfig.method || ((authConfig.user && authConfig.password) ? 'md5' : 'auto');
        this.authenticator = authMethod === 'trust'
            ? null
            : new Authenticator(authConfig.user || null, authConfig.password || null, { method: authMethod });

        if (tlsConfig) {
            const minVersion = tlsConfig.minVersion || 'TLSv1.2';
            // Validate PEM buffers upfront so misconfigured certs fail fast at startup
            tls.createSecureContext({
                key: tlsConfig.key,
                cert: tlsConfig.cert,
                ca: tlsConfig.ca,
                minVersion
            });
            this.tlsConfig = { ...tlsConfig, minVersion };
        } else {
            this.tlsConfig = null;
        }
    }

    /**
     * Starts the pgwire server.
     */
    start() {
        this.server = net.createServer((socket) => {
            const client = `${socket.remoteAddress}:${socket.remotePort}`;
            if (isPgWireDebugEnabled()) {
                console.log(`[PgWire] Client connected: ${client}`);
            }

            // Only arm idle timeouts when explicitly configured so pooled connections stay alive by default
            if (this.socketTimeoutMs > 0) {
                socket.setTimeout(this.socketTimeoutMs);
                socket.on('timeout', () => {
                    console.error(`[PgWire] Client ${client} timed out after ${this.socketTimeoutMs} ms`);
                    socket.end();
                });
            }

            const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

            new ProtocolHandler(socket, (query, callback, options) => {
                QueryProxy.execute(query, session, callback, options);
            }, session, this.authenticator, this.tlsConfig);

            socket.on('end', () => {
                cleanupSession(session);
                if (isPgWireDebugEnabled()) {
                    console.log(`[PgWire] Client disconnected: ${client}`);
                }
            });

            socket.on('close', () => {
                cleanupSession(session);
            });

            socket.on('error', (error) => {
                cleanupSession(session);
                console.error(`[PgWire] Socket error for client ${client}: ${error.message}`);
            });
        });

        const mode = this.authenticator ? this.authenticator.method.toUpperCase() : 'trust';
        const tlsMode = this.tlsConfig ? `, tls: ${this.tlsConfig.mode || 'prefer'}` : '';
        this.server.listen(this.port, this.host, () => {
            console.log(`[PgWire] PostgreSQL Wire Protocol server listening on ${this.host}:${this.port} (auth: ${mode}${tlsMode})`);
        });

        this.server.on('error', (error) => {
            if (error.code === 'EADDRINUSE') {
                console.error(`[PgWire] Port ${this.port} is already in use.`);
            } else {
                console.error(`[PgWire] Server error: ${error.message}`);
            }
        });
    }

    close() {
        if (this.server) {
            this.server.close();
            console.log('[PgWire] Server closed');
        }
    }
}
