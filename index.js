import net from 'net';
import parseSql from './parser/index.js';
import executeSql, { ValidationError, DivisionByZeroError, shutdown } from './execution-engine/index.js';
import { PgWireServer } from './networking/pgwire/PgWireServer.js';

const port = process.env.PORT || 3003;
const pgwirePort = process.env.PG_WIRE_PORT || 5432;
const host = process.env.HOST || "127.0.0.1";
const socketTimeout = process.env.SOCKET_TIMEOUT_MS || 30000;

const server = net.createServer((socket) => {
    const client = `${socket.remoteAddress}:${socket.remotePort}`;
    console.log(`Client connected: ${client}`);
    let message = '';

    socket.setTimeout(socketTimeout);

    socket.on('data', async (data) => {
        message += data.toString().trim();
        console.log(`Received from client ${client}: ${message}`);

        if (message.endsWith("\0")) {
            let response = null;

            try {
                const ast = parseSql(message.slice(0, message.length - 1));

                console.dir(ast, {
                    showHidden: true,
                    showColors: true,
                    depth: null
                });

                if (!socket.session) {
                    socket.session = { transaction: null, searchPath: ['public'] };
                }

                response = await executeSql(ast, socket.session);
            } catch (e) {
                console.error(e);
                if (socket.session && socket.session.transaction) {
                    socket.session.transaction.failed = true;
                }
                let errorType = 'parsing_error';
                if (e instanceof DivisionByZeroError) {
                    errorType = 'division_by_zero_error';
                } else if (e instanceof ValidationError) {
                    errorType = 'validation_error';
                }

                response = `${JSON.stringify({ status: 'error', error_type: errorType, message: e.message })}\0`;
            }

            const flushed = socket.write(response, 'utf8', () => {
                console.log(`Response <${response}> sent through socket`);
            });
            console.log(`Written data is flushed: ${flushed}`);
            message = '';
        }
    });

    socket.on('end', () => {
        console.log(`Client disconnected: ${client}`);
    });

    socket.on('error', (error) => {
        console.error(`Socket error for client ${client}: ${error.message}`);
        message = '';
    });

    socket.on('timeout', () => {
        console.error(`Client ${client} timed out after ${socketTimeout} ms`);
        socket.end();
    });
});

server.listen(port, host, () => {
    console.log(`TPC server listening on ${host}:${port}`);
});

const pgAuthConfig = {
    user: process.env.PG_USER || undefined,
    password: process.env.PG_PASSWORD || undefined,
};
const pgWireServer = new PgWireServer(pgwirePort, host, socketTimeout, pgAuthConfig);
pgWireServer.start();

server.on('error', (error) => {
    if (error.code === 'EADDRINUSE') {
        console.error(`Port ${port} is already in use. Please choose a different port or stop the other process.`);
    } else {
        console.error(`Server error: ${error.message}`);
    }

    process.exit(1);
});

server.on('close', () => {
    console.log('TCP server closed');
});

let shutdownInProgress = false;

/**
 * Graceful shutdown handler for SIGTERM/SIGINT.
 * Closes the TCP server, flushes all data to SSTables, truncates the WAL,
 * and exits cleanly.
 * @param {string} signal - The signal that triggered shutdown
 */
async function handleShutdown(signal) {
    if (shutdownInProgress) return;
    shutdownInProgress = true;

    console.log(`Received ${signal}, shutting down gracefully...`);
    server.close();
    pgWireServer.close();

    try {
        await shutdown();
    } catch (err) {
        console.error('Error during shutdown:', err);
    }

    process.exit(0);
}

process.on('SIGTERM', () => handleShutdown('SIGTERM'));
process.on('SIGINT', () => handleShutdown('SIGINT'));
