import net from 'net';
import parseSql from './parser/index.js';
import executeSql, { ValidationError, DivisionByZeroError } from './execution-engine/index.js';

const port = process.env.PORT || 3003;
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
                    socket.session = { transaction: null };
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

                response = `{"status":"error","error_type":"${errorType}","message":"${e.message}"}\0`;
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
