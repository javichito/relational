import net from 'net';
import { startServer, stopServer } from './testUtils.js';

class PgWireClient {
    constructor(port) {
        this.port = port;
        this.socket = new net.Socket();
        this.buffer = Buffer.alloc(0);
        this.messageQueue = [];
        this.waitingResolve = null;
    }

    async connect(user = 'postgres', database = 'test', extraParams = {}) {
        return new Promise((resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error('Connect timeout')), 5000);

            this.socket.connect(this.port, '127.0.0.1', () => {
                this.socket.write(PgWireClient.buildStartupMessage(user, database, extraParams));
            });

            this.socket.on('error', (err) => {
                clearTimeout(timeout);
                reject(err);
            });

            this.socket.on('data', (data) => {
                this.buffer = Buffer.concat([this.buffer, data]);
                this._drainBuffer();
            });

            this._collectUntilReadyForQuery().then((msgs) => {
                clearTimeout(timeout);
                resolve(msgs);
            });
        });
    }

    async query(sql) {
        this.socket.write(PgWireClient.buildQueryMessage(sql));
        return this._collectUntilReadyForQuery();
    }

    async terminate() {
        return new Promise((resolve) => {
            this.socket.on('close', () => resolve());
            const buf = Buffer.alloc(5);
            buf.write('X', 0);
            buf.writeUInt32BE(4, 1);
            this.socket.write(buf);
        });
    }

    destroy() {
        this.socket.destroy();
    }

    _drainBuffer() {
        while (this.buffer.length >= 5) {
            const type = String.fromCharCode(this.buffer[0]);
            const len = this.buffer.readUInt32BE(1);
            const totalLen = 1 + len;
            if (this.buffer.length < totalLen) break;

            const payload = this.buffer.subarray(5, totalLen);
            this.buffer = this.buffer.subarray(totalLen);

            const msg = { type, length: len, payload };
            this._parseMessageFields(msg);

            if (this.waitingResolve) {
                this.messageQueue.push(msg);
                this.waitingResolve.check();
            } else {
                this.messageQueue.push(msg);
            }
        }
    }

    _parseMessageFields(msg) {
        switch (msg.type) {
            case 'R': {
                msg.authType = msg.payload.readUInt32BE(0);
                break;
            }
            case 'Z': {
                msg.transactionStatus = String.fromCharCode(msg.payload[0]);
                break;
            }
            case 'C': {
                msg.tag = msg.payload.toString('utf8', 0, msg.payload.length - 1);
                break;
            }
            case 'T': {
                msg.fieldCount = msg.payload.readInt16BE(0);
                msg.fields = [];
                let offset = 2;
                for (let i = 0; i < msg.fieldCount; i++) {
                    const nullIdx = msg.payload.indexOf(0, offset);
                    const name = msg.payload.toString('utf8', offset, nullIdx);
                    const infoStart = nullIdx + 1;
                    const typeOid = msg.payload.readUInt32BE(infoStart + 6);
                    const typeLen = msg.payload.readInt16BE(infoStart + 10);
                    const typeMod = msg.payload.readInt32BE(infoStart + 12);
                    offset = infoStart + 18;
                    msg.fields.push({ name, typeOid, typeLen, typeMod });
                }
                break;
            }
            case 'D': {
                msg.columnCount = msg.payload.readInt16BE(0);
                msg.values = [];
                let off = 2;
                for (let i = 0; i < msg.columnCount; i++) {
                    const colLen = msg.payload.readInt32BE(off);
                    off += 4;
                    if (colLen === -1) {
                        msg.values.push(null);
                    } else {
                        msg.values.push(msg.payload.toString('utf8', off, off + colLen));
                        off += colLen;
                    }
                }
                break;
            }
        }
    }

    _collectUntilReadyForQuery() {
        return new Promise((resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error('Query timeout waiting for ReadyForQuery')), 10000);
            const collected = [];

            const check = () => {
                while (this.messageQueue.length > 0) {
                    const msg = this.messageQueue.shift();
                    collected.push(msg);
                    if (msg.type === 'Z') {
                        clearTimeout(timeout);
                        this.waitingResolve = null;
                        resolve(collected);
                        return;
                    }
                }
            };
            this.waitingResolve = { check };
            check();
        });
    }

    static buildStartupMessage(user = 'postgres', database = 'test', extraParams = {}) {
        let paramStr = `user\0${user}\0database\0${database}\0`;
        for (const [key, value] of Object.entries(extraParams)) {
            paramStr += `${key}\0${value}\0`;
        }
        paramStr += '\0';
        const payload = Buffer.from(paramStr, 'utf8');
        const length = 4 + 4 + payload.length;
        const buffer = Buffer.alloc(length);
        buffer.writeUInt32BE(length, 0);
        buffer.writeUInt32BE(196608, 4); // Protocol version 3.0
        payload.copy(buffer, 8);
        return buffer;
    }

    static buildQueryMessage(sql) {
        const payload = Buffer.from(sql + '\0', 'utf8');
        const length = 4 + payload.length;
        const buffer = Buffer.alloc(1 + length);
        buffer.write('Q', 0);
        buffer.writeUInt32BE(length, 1);
        payload.copy(buffer, 5);
        return buffer;
    }
}

function findMsg(msgs, type) {
    return msgs.find(m => m.type === type);
}

describe('PgWire Compatibility Features', () => {
    let server;
    let pgWirePort;

    beforeAll(async () => {
        // Use a random port to avoid port sharing conflicts between concurrent test runners.
        pgWirePort = Math.floor(Math.random() * 10000) + 15000;
        process.env.PG_WIRE_PORT = pgWirePort.toString();
        server = await startServer(true);
    }, 20000);

    afterAll(() => {
        stopServer(server);
    });

    test('Identifier Case Folding', async () => {
        const client = new PgWireClient(pgWirePort);
        await client.connect();

        // CREATE TABLE with mixed case unquoted table/column names.
        await client.query('CREATE TABLE CaseFoldTable (ColId INT, ColName TEXT);');

        // INSERT using uppercase unquoted table name and columns.
        const insertMsgs = await client.query('INSERT INTO CASEFOLDTABLE (COLID, COLNAME) VALUES (42, \'test case\');');
        const insertTag = findMsg(insertMsgs, 'C');
        expect(insertTag.tag).toBe('INSERT');

        // SELECT using lowercase unquoted table and columns.
        const selectMsgs = await client.query('select colid, colname from casefoldtable;');
        const dataRow = findMsg(selectMsgs, 'D');
        expect(dataRow).toBeDefined();
        expect(dataRow.values[0]).toBe('42');
        expect(dataRow.values[1]).toBe('test case');

        client.destroy();
    });

    test('SQL Double Single-Quote Escaping', async () => {
        const client = new PgWireClient(pgWirePort);
        await client.connect();

        await client.query('CREATE TABLE EscapedQuotesTable (val TEXT);');

        // Insert a string literal containing double single-quotes representing an escaped quote.
        await client.query('INSERT INTO EscapedQuotesTable VALUES (\'It\'\'s working!\');');

        const selectMsgs = await client.query('SELECT val FROM EscapedQuotesTable;');
        const dataRow = findMsg(selectMsgs, 'D');
        expect(dataRow).toBeDefined();
        expect(dataRow.values[0]).toBe("It's working!");

        client.destroy();
    });

    test('PostgreSQL Type Aliases', async () => {
        const client = new PgWireClient(pgWirePort);
        await client.connect();

        // Create table with PostgreSQL data type aliases (int4, int8, int2, float4, float8, bpchar).
        await client.query('CREATE TABLE TypeAliasesTable (a int4, b int8, c int2, d bpchar(12), e float4, f float8);');

        // Cast value via standard PostgreSQL cast format value::type.
        const selectMsgs = await client.query('SELECT \'123\'::int4, \'4.56\'::float8;');
        const dataRow = findMsg(selectMsgs, 'D');
        expect(dataRow).toBeDefined();
        expect(dataRow.values[0]).toBe('123');
        expect(dataRow.values[1]).toBe('4.56');

        client.destroy();
    });

    test('Transaction Command Tags', async () => {
        const client = new PgWireClient(pgWirePort);
        await client.connect();

        // Execute BEGIN and check for correct tag header response.
        const beginMsgs = await client.query('BEGIN;');
        const beginTag = findMsg(beginMsgs, 'C');
        expect(beginTag.tag).toBe('BEGIN');

        // Execute COMMIT and check for correct tag header response.
        const commitMsgs = await client.query('COMMIT;');
        const commitTag = findMsg(commitMsgs, 'C');
        expect(commitTag.tag).toBe('COMMIT');

        // Execute BEGIN + ROLLBACK and check for correct tag header response.
        await client.query('BEGIN;');
        const rollbackMsgs = await client.query('ROLLBACK;');
        const rollbackTag = findMsg(rollbackMsgs, 'C');
        expect(rollbackTag.tag).toBe('ROLLBACK');

        client.destroy();
    });
});
