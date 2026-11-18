import net from 'net';
import { ProtocolHandler } from './ProtocolHandler.js';
import { QueryProxy } from './QueryProxy.js';
import { Authenticator } from './Authenticator.js';

/**
 * PostgreSQL Wire Protocol Server
 * Listens for standard Postgres clients executing standard protocols.
 */
export class PgWireServer {
    /**
     * Creates a new PgWireServer
     * @param {number} port 
     * @param {string} host 
     * @param {number} socketTimeoutMs - Idle socket timeout in milliseconds
     * @param {{ user?: string, password?: string }} authConfig - Optional MD5 auth credentials; omit for trust mode
     */
    constructor(port = 5432, host = '127.0.0.1', socketTimeoutMs = 30000, authConfig = {}) {
        this.port = port;
        this.host = host;
        this.socketTimeoutMs = socketTimeoutMs;
        this.server = null;

        this.authenticator = (authConfig.user && authConfig.password)
            ? new Authenticator(authConfig.user, authConfig.password)
            : null;
    }

    /**
     * Starts the pgwire server.
     */
    start() {
        this.server = net.createServer((socket) => {
            const client = `${socket.remoteAddress}:${socket.remotePort}`;
            console.log(`[PgWire] Client connected: ${client}`);

            socket.setTimeout(this.socketTimeoutMs);

            const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

            new ProtocolHandler(socket, (query, callback) => {
                QueryProxy.execute(query, session, callback);
            }, session, this.authenticator);

            socket.on('end', () => {
                console.log(`[PgWire] Client disconnected: ${client}`);
            });

            socket.on('error', (error) => {
                console.error(`[PgWire] Socket error for client ${client}: ${error.message}`);
            });

            socket.on('timeout', () => {
                console.error(`[PgWire] Client ${client} timed out after ${this.socketTimeoutMs} ms`);
                socket.end();
            });
        });

        const mode = this.authenticator ? 'MD5' : 'trust';
        this.server.listen(this.port, this.host, () => {
            console.log(`[PgWire] PostgreSQL Wire Protocol server listening on ${this.host}:${this.port} (auth: ${mode})`);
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
