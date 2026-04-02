import net from 'net';
import { startServer, stopServer } from './testUtils.js';

describe('PgWire Protocol Integration', () => {
    let server;
    let pgWirePort = 5432;

    beforeAll(async () => {
        // Set a random port for PG Wire to avoid EADDRINUSE in concurrent test runs
        pgWirePort = Math.floor(Math.random() * 10000) + 15000;
        process.env.PG_WIRE_PORT = pgWirePort.toString();
        // Start server cleanly
        server = await startServer(true);
    }, 20000);

    afterAll(() => {
        stopServer(server);
    });

    function createStartupMessage() {
        const payload = Buffer.from("user\0postgres\0database\0test\0\0", 'utf8');
        const length = 4 + 4 + payload.length; // Length field + Protocol + Payload
        const buffer = Buffer.alloc(length);
        buffer.writeUInt32BE(length, 0);       // Length
        buffer.writeUInt32BE(196608, 4);       // Protocol version 3.0
        payload.copy(buffer, 8);               // Payload
        return buffer;
    }

    function createQueryMessage(query) {
        const payload = Buffer.from(query + '\0', 'utf8');
        const length = 4 + payload.length;
        const buffer = Buffer.alloc(1 + length);
        buffer.write('Q', 0);
        buffer.writeUInt32BE(length, 1);
        payload.copy(buffer, 5);
        return buffer;
    }

    function runPgWireTest(queryToRun, expectedTagMatcher) {
        return new Promise((resolve, reject) => {
            const client = new net.Socket();
            let state = 'STARTUP';
            const receivedTypes = [];
            let errorMsg = null;

            client.connect(pgWirePort, '127.0.0.1', () => {
                client.write(createStartupMessage());
            });

            client.on('error', (err) => {
                reject(err);
            });

            client.on('data', (data) => {
                let offset = 0;
                while (offset < data.length) {
                    const type = String.fromCharCode(data[offset]);
                    receivedTypes.push(type);

                    if (state === 'STARTUP' && type === 'R') { // Authentication request
                        const len = data.readUInt32BE(offset + 1);
                        offset += 1 + len;
                        state = 'AUTH';
                    } else if (state === 'AUTH' && type === 'Z') {
                        const len = data.readUInt32BE(offset + 1);
                        offset += 1 + len;
                        // Now send a query!
                        client.write(createQueryMessage(queryToRun));
                        state = 'QUERY';
                    } else if (type === 'E') { // ErrorResponse
                        const len = data.readUInt32BE(offset + 1);
                        errorMsg = "Received Error Response";
                        offset += 1 + len;
                    } else if (['T', 'D', 'C'].includes(type) && state === 'QUERY') {
                        const len = data.readUInt32BE(offset + 1);
                        if (type === 'C') {
                            const tag = data.toString('utf8', offset + 5, offset + 1 + len - 1);
                            if (expectedTagMatcher && !expectedTagMatcher.test(tag)) {
                                errorMsg = `Unexpected tag: ${tag}`;
                            }
                        }
                        offset += 1 + len;
                    } else if (type === 'Z' && state === 'QUERY') { // ReadyForQuery
                        const len = data.readUInt32BE(offset + 1);
                        offset += 1 + len;
                        client.destroy(); 
                        if (errorMsg) return reject(new Error(errorMsg));
                        resolve(receivedTypes);
                    } else {
                        offset = data.length; // Break naive parsing
                    }
                }
            });
        });
    }

    test('Should establish connection and execute SELECT statement safely', async () => {
        const msgLog = await runPgWireTest('SELECT 1', /^SELECT \d+$/);
        // We expect an Authentication request ('R'), then ReadyForQuery ('Z')
        // Then after the query ('SELECT 1'): RowDescription ('T'), DataRow ('D'), CommandComplete ('C'), ReadyForQuery ('Z')
        expect(msgLog).toEqual(expect.arrayContaining(['R', 'Z', 'T', 'D', 'C', 'Z']));
    });

    test('Should establish connection and execute empty query statement safely', async () => {
        const msgLog = await runPgWireTest('', /^SELECT 0$/);
        // Expect an empty result flow (CommandComplete, ReadyForQuery)
        expect(msgLog).toEqual(expect.arrayContaining(['R', 'Z', 'C', 'Z']));
    });
});
