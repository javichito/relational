import net from 'net';
import { ProtocolHandler } from './ProtocolHandler.js';
import { QueryProxy } from './QueryProxy.js';

/**
 * PostgreSQL Wire Protocol Server
 * Listens for standard Postgres clients executing standard protocols.
 */
export class PgWireServer {
    /**
     * Creates a new PgWireServer
     * @param {number} port 
     * @param {string} host 
     */
    constructor(port = 5432, host = '127.0.0.1') {
        this.port = port;
        this.host = host;
        this.server = null;
    }

    /**
     * Starts the pgwire server.
     */
    start() {
        this.server = net.createServer((socket) => {
            const client = `${socket.remoteAddress}:${socket.remotePort}`;
            console.log(`[PgWire] Client connected: ${client}`);

            if (!socket.session) {
                socket.session = { transaction: null };
            }

            new ProtocolHandler(socket, (query, callback) => {
                QueryProxy.execute(query, socket.session, callback);
            });


            socket.on('end', () => {
                console.log(`[PgWire] Client disconnected: ${client}`);
            });

            socket.on('error', (error) => {
                console.error(`[PgWire] Socket error for client ${client}: ${error.message}`);
            });
        });

        this.server.listen(this.port, this.host, () => {
            console.log(`[PgWire] PostgreSQL Wire Protocol server listening on ${this.host}:${this.port}`);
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
