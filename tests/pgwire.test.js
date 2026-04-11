import net from 'net';
import crypto from 'crypto';
import { spawn } from 'child_process';
import path from 'path';
import fs from 'fs';
import os from 'os';
import { fileURLToPath } from 'url';
import { startServer, stopServer } from './testUtils.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

/**
 * PgWire protocol test client with proper TCP frame buffering.
 * Accumulates data across TCP segments and parses complete pgwire
 * messages only when enough bytes are available.
 */
class PgWireClient {
    constructor(port) {
        this.port = port;
        this.socket = new net.Socket();
        this.buffer = Buffer.alloc(0);
        this.messageQueue = [];
        this.waitingResolve = null;
    }

    /**
     * Connects to the pgwire server and performs the startup handshake.
     * @param {string} user - Username for the startup message
     * @param {string} database - Database name for the startup message
     * @returns {Promise<object[]>} The messages received during handshake (R, Z)
     */
    async connect(user = 'postgres', database = 'test') {
        return new Promise((resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error('Connect timeout')), 5000);

            this.socket.connect(this.port, '127.0.0.1', () => {
                this.socket.write(PgWireClient.buildStartupMessage(user, database));
            });

            this.socket.on('error', (err) => {
                clearTimeout(timeout);
                reject(err);
            });

            this.socket.on('data', (data) => {
                this.buffer = Buffer.concat([this.buffer, data]);
                this._drainBuffer();
            });

            // Wait for R + Z (AuthOk + ReadyForQuery)
            this._waitForMessages(2).then((msgs) => {
                clearTimeout(timeout);
                resolve(msgs);
            });
        });
    }

    /**
     * Connects with MD5 authentication: sends StartupMessage, receives MD5 challenge,
     * computes the hash, sends PasswordMessage, and waits for AuthOk + ReadyForQuery.
     * @param {string} user - Username
     * @param {string} password - Plaintext password
     * @returns {Promise<object[]>} All handshake messages [MD5Challenge, AuthOk, ReadyForQuery]
     */
    async connectWithMD5(user, password) {
        return new Promise((resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error('MD5 connect timeout')), 5000);

            this.socket.connect(this.port, '127.0.0.1', () => {
                this.socket.write(PgWireClient.buildStartupMessage(user, 'test'));
            });

            this.socket.on('error', (err) => {
                clearTimeout(timeout);
                reject(err);
            });

            this.socket.on('data', (data) => {
                this.buffer = Buffer.concat([this.buffer, data]);
                this._drainBuffer();
            });

            // First, wait for the MD5 challenge (R with authType=5)
            this._waitForMessages(1).then((challengeMsgs) => {
                const challenge = challengeMsgs[0];
                if (challenge.type !== 'R' || challenge.authType !== 5) {
                    clearTimeout(timeout);
                    reject(new Error(`Expected MD5 challenge (R/5), got ${challenge.type}/${challenge.authType}`));
                    return;
                }

                const salt = challenge.salt;
                const hash = PgWireClient.computeMD5Hash(user, password, salt);
                this.socket.write(PgWireClient.buildPasswordMessage(hash));

                // Now wait for AuthOk + ReadyForQuery
                this._waitForMessages(2).then((authMsgs) => {
                    clearTimeout(timeout);
                    resolve([challenge, ...authMsgs]);
                });
            });
        });
    }

    /**
     * Connects with MD5 but sends a wrong password, expecting an error.
     * @param {string} user - Username
     * @param {string} wrongPassword - A wrong password
     * @returns {Promise<object[]>} Messages received (MD5 challenge + ErrorResponse)
     */
    async connectWithMD5WrongPassword(user, wrongPassword) {
        return new Promise((resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error('MD5 wrong-password connect timeout')), 5000);

            this.socket.connect(this.port, '127.0.0.1', () => {
                this.socket.write(PgWireClient.buildStartupMessage(user, 'test'));
            });

            this.socket.on('error', (err) => {
                clearTimeout(timeout);
                reject(err);
            });

            this.socket.on('data', (data) => {
                this.buffer = Buffer.concat([this.buffer, data]);
                this._drainBuffer();
            });

            this._waitForMessages(1).then((challengeMsgs) => {
                const challenge = challengeMsgs[0];
                if (challenge.type !== 'R' || challenge.authType !== 5) {
                    clearTimeout(timeout);
                    reject(new Error(`Expected MD5 challenge (R/5), got ${challenge.type}/${challenge.authType}`));
                    return;
                }

                const salt = challenge.salt;
                const hash = PgWireClient.computeMD5Hash(user, wrongPassword, salt);
                this.socket.write(PgWireClient.buildPasswordMessage(hash));

                // Expect ErrorResponse (E)
                this._waitForMessages(1).then((errorMsgs) => {
                    clearTimeout(timeout);
                    resolve([challenge, ...errorMsgs]);
                });
            });
        });
    }

    /**
     * Sends a Simple Query message and collects all response messages
     * until the next ReadyForQuery ('Z').
     * @param {string} sql
     * @returns {Promise<object[]>} All messages in the response
     */
    async query(sql) {
        this.socket.write(PgWireClient.buildQueryMessage(sql));
        return this._collectUntilReadyForQuery();
    }

    /**
     * Sends a Terminate message ('X') and waits for the socket to close.
     * @returns {Promise<void>}
     */
    async terminate() {
        return new Promise((resolve) => {
            this.socket.on('close', () => resolve());
            const buf = Buffer.alloc(5);
            buf.write('X', 0);
            buf.writeUInt32BE(4, 1);
            this.socket.write(buf);
        });
    }

    /**
     * Sends an SSL Request and returns the single-byte server response.
     * @returns {Promise<string>} 'N' for denied, 'S' for accepted
     */
    async sendSSLRequest() {
        return new Promise((resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error('SSL request timeout')), 5000);
            const buf = Buffer.alloc(8);
            buf.writeUInt32BE(8, 0);
            buf.writeUInt32BE(80877103, 4); // SSLRequest magic
            this.socket.write(buf);

            // SSL response is a single unframed byte, not a standard pgwire message
            const onData = (data) => {
                clearTimeout(timeout);
                this.socket.removeListener('data', onData);
                resolve(String.fromCharCode(data[0]));
                // Re-buffer any remaining bytes after the single SSL response byte
                if (data.length > 1) {
                    this.buffer = Buffer.concat([this.buffer, data.subarray(1)]);
                    this._drainBuffer();
                }
            };
            this.socket.on('data', onData);
        });
    }

    /**
     * Performs SSL-prefixed connection: SSLRequest → 'N' → normal startup.
     * @returns {Promise<{sslResponse: string, handshake: object[]}>}
     */
    async connectWithSSL() {
        return new Promise((resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error('SSL connect timeout')), 5000);

            this.socket.connect(this.port, '127.0.0.1', async () => {
                try {
                    const sslResponse = await this.sendSSLRequest();

                    // Re-attach the standard data handler for the real startup
                    this.socket.on('data', (data) => {
                        this.buffer = Buffer.concat([this.buffer, data]);
                        this._drainBuffer();
                    });

                    this.socket.write(PgWireClient.buildStartupMessage());
                    const handshake = await this._waitForMessages(2);
                    clearTimeout(timeout);
                    resolve({ sslResponse, handshake });
                } catch (err) {
                    clearTimeout(timeout);
                    reject(err);
                }
            });

            this.socket.on('error', (err) => {
                clearTimeout(timeout);
                reject(err);
            });
        });
    }

    destroy() {
        this.socket.destroy();
    }

    // --- Message parsing ---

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
                // Check the waiting condition
                this.waitingResolve.check();
            } else {
                this.messageQueue.push(msg);
            }
        }
    }

    _parseMessageFields(msg) {
        switch (msg.type) {
            case 'R': { // Authentication
                msg.authType = msg.payload.readUInt32BE(0);
                if (msg.authType === 5 && msg.payload.length >= 8) {
                    msg.salt = msg.payload.subarray(4, 8);
                }
                break;
            }
            case 'Z': { // ReadyForQuery
                msg.transactionStatus = String.fromCharCode(msg.payload[0]);
                break;
            }
            case 'C': { // CommandComplete
                msg.tag = msg.payload.toString('utf8', 0, msg.payload.length - 1);
                break;
            }
            case 'T': { // RowDescription
                msg.fieldCount = msg.payload.readInt16BE(0);
                msg.fields = [];
                let offset = 2;
                for (let i = 0; i < msg.fieldCount; i++) {
                    const nullIdx = msg.payload.indexOf(0, offset);
                    const name = msg.payload.toString('utf8', offset, nullIdx);
                    offset = nullIdx + 1 + 18; // skip null byte + 18 byte field info
                    msg.fields.push(name);
                }
                break;
            }
            case 'D': { // DataRow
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
            case 'E': { // ErrorResponse
                msg.errorFields = {};
                let pos = 0;
                while (pos < msg.payload.length) {
                    const fieldType = String.fromCharCode(msg.payload[pos]);
                    if (fieldType === '\0') break;
                    pos++;
                    const nullPos = msg.payload.indexOf(0, pos);
                    const value = msg.payload.toString('utf8', pos, nullPos);
                    msg.errorFields[fieldType] = value;
                    pos = nullPos + 1;
                }
                break;
            }
        }
    }

    _waitForMessages(count) {
        return new Promise((resolve) => {
            const check = () => {
                if (this.messageQueue.length >= count) {
                    this.waitingResolve = null;
                    resolve(this.messageQueue.splice(0, count));
                }
            };
            this.waitingResolve = { check };
            check();
        });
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

    // --- Message builders ---

    static buildStartupMessage(user = 'postgres', database = 'test') {
        const payload = Buffer.from(`user\0${user}\0database\0${database}\0\0`, 'utf8');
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

    /**
     * Builds a PasswordMessage for MD5 authentication.
     * Format: 'p' (int32 length) (string hash) \0
     * @param {string} hash - The MD5 hash string (e.g. "md5abc123...")
     * @returns {Buffer}
     */
    static buildPasswordMessage(hash) {
        const payload = Buffer.from(hash + '\0', 'utf8');
        const length = 4 + payload.length;
        const buffer = Buffer.alloc(1 + length);
        buffer.write('p', 0);
        buffer.writeUInt32BE(length, 1);
        payload.copy(buffer, 5);
        return buffer;
    }

    /**
     * Computes the PostgreSQL MD5 password hash.
     * Algorithm: "md5" + md5(md5(password + user) + salt)
     * @param {string} user - Username
     * @param {string} password - Plaintext password
     * @param {Buffer} salt - 4-byte salt from the server
     * @returns {string} The MD5 hash string
     */
    static computeMD5Hash(user, password, salt) {
        const inner = crypto
            .createHash('md5')
            .update(password + user)
            .digest('hex');

        const outer = 'md5' + crypto
            .createHash('md5')
            .update(Buffer.concat([Buffer.from(inner, 'utf8'), salt]))
            .digest('hex');

        return outer;
    }
}

// --- Helper to extract messages by type ---
function findMsg(msgs, type) {
    return msgs.find(m => m.type === type);
}
function findAllMsgs(msgs, type) {
    return msgs.filter(m => m.type === type);
}

const SERVER_PATH = path.resolve(__dirname, '../index.js');
const NODE_PATH = process.execPath;

/**
 * Waits for a TCP port to accept connections.
 * @param {number} port
 * @param {number} maxRetries
 */
async function waitForPort(port, maxRetries = 20) {
    for (let i = 0; i < maxRetries; i++) {
        try {
            const sock = new net.Socket();
            await new Promise((resolve, reject) => {
                sock.connect(port, '127.0.0.1', () => {
                    sock.end();
                    resolve();
                });
                sock.on('error', reject);
            });
            return;
        } catch {
            await new Promise(r => setTimeout(r, 200));
        }
    }
    throw new Error(`Port ${port} did not become available`);
}

describe('PgWire Protocol Integration', () => {
    let server;
    let pgWirePort;

    beforeAll(async () => {
        pgWirePort = Math.floor(Math.random() * 10000) + 15000;
        process.env.PG_WIRE_PORT = pgWirePort.toString();
        server = await startServer(true);
    }, 20000);

    afterAll(() => {
        stopServer(server);
    });

    // ======================================================================
    // P0: Must-have tests
    // ======================================================================

    describe('P0: Connection lifecycle', () => {
        test('Should complete startup handshake with AuthOk and ReadyForQuery', async () => {
            const client = new PgWireClient(pgWirePort);
            const handshake = await client.connect();

            expect(handshake).toHaveLength(2);
            expect(handshake[0].type).toBe('R');
            expect(handshake[0].authType).toBe(0); // AuthenticationOk
            expect(handshake[1].type).toBe('Z');
            expect(handshake[1].transactionStatus).toBe('I'); // Idle

            client.destroy();
        });

        test('Should handle Terminate message and close socket cleanly', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();
            await client.terminate();
            // If we reach here without timeout, the socket closed cleanly
        });
    });

    describe('P0: Query execution', () => {
        test('Should execute SELECT and return RowDescription + DataRow + CommandComplete', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query('SELECT 1');
            const types = msgs.map(m => m.type);

            // Verify message order: T → D → C → Z
            expect(types).toEqual(['T', 'D', 'C', 'Z']);

            const rowDesc = findMsg(msgs, 'T');
            expect(rowDesc.fieldCount).toBe(1);

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow.columnCount).toBe(1);
            expect(dataRow.values[0]).toBe('1');

            const cmdComplete = findMsg(msgs, 'C');
            expect(cmdComplete.tag).toMatch(/^SELECT \d+$/);

            client.destroy();
        });

        test('Should handle empty query string', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query('');
            const types = msgs.map(m => m.type);

            expect(types).toContain('C');
            expect(types).toContain('Z');
            // Empty query should not produce RowDescription or DataRow
            expect(types).not.toContain('T');
            expect(types).not.toContain('D');

            client.destroy();
        });

        test('Should execute DDL (CREATE TABLE) and return CommandComplete', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query('CREATE TABLE pgwire_test (id INTEGER, name TEXT)');
            const types = msgs.map(m => m.type);

            // DDL should produce CommandComplete + ReadyForQuery, no RowDescription
            expect(types).toContain('C');
            expect(types).toContain('Z');
            expect(types).not.toContain('T');

            // Cleanup
            await client.query('DROP TABLE pgwire_test');
            client.destroy();
        });

        test('Should execute multiple sequential queries on one connection', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Query 1: DDL
            const msgs1 = await client.query('CREATE TABLE pgwire_multi (id INTEGER, val TEXT)');
            expect(findMsg(msgs1, 'Z').transactionStatus).toBe('I');

            // Query 2: DML
            const msgs2 = await client.query("INSERT INTO pgwire_multi VALUES (1, 'hello')");
            expect(findMsg(msgs2, 'C')).toBeDefined();
            expect(findMsg(msgs2, 'Z').transactionStatus).toBe('I');

            // Query 3: SELECT
            const msgs3 = await client.query('SELECT val FROM pgwire_multi WHERE id = 1');
            const dataRow = findMsg(msgs3, 'D');
            expect(dataRow.values[0]).toBe('hello');

            // Query 4: Cleanup
            await client.query('DROP TABLE pgwire_multi');

            client.destroy();
        });
    });

    describe('P0: Error handling', () => {
        test('Should return ErrorResponse for invalid SQL and keep connection alive', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Send invalid SQL
            const msgs = await client.query('SELECT * FROM this_table_does_not_exist_at_all');
            const errorMsg = findMsg(msgs, 'E');
            expect(errorMsg).toBeDefined();
            expect(errorMsg.errorFields.S).toBe('ERROR');

            // Connection should still be alive — send a valid query
            const msgs2 = await client.query('SELECT 42');
            const dataRow = findMsg(msgs2, 'D');
            expect(dataRow.values[0]).toBe('42');

            client.destroy();
        });
    });

    // ======================================================================
    // P0: MD5 Authentication
    // ======================================================================

    describe('P0: MD5 Authentication', () => {
        let authServer;
        let authPort;
        let authDataDir;
        const TEST_USER = 'testuser';
        const TEST_PASSWORD = 'testpass123';

        beforeAll(async () => {
            authPort = Math.floor(Math.random() * 10000) + 26000;
            const tcpPort = Math.floor(Math.random() * 10000) + 37000;
            authDataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'rgsql-auth-'));

            authServer = spawn(NODE_PATH, [SERVER_PATH], {
                env: {
                    ...process.env,
                    PORT: tcpPort.toString(),
                    PG_WIRE_PORT: authPort.toString(),
                    PG_USER: TEST_USER,
                    PG_PASSWORD: TEST_PASSWORD,
                    DATA_DIR: authDataDir,
                },
                stdio: ['ignore', 'pipe', 'pipe'],
            });

            authServer.stdout.on('data', () => {});
            authServer.stderr.on('data', () => {});

            await waitForPort(authPort);
        }, 20000);

        afterAll(() => {
            if (authServer) authServer.kill();
            if (authDataDir) fs.rmSync(authDataDir, { recursive: true, force: true });
        });

        test('Should authenticate with correct MD5 credentials', async () => {
            const client = new PgWireClient(authPort);
            const msgs = await client.connectWithMD5(TEST_USER, TEST_PASSWORD);

            // msgs: [MD5Challenge, AuthOk, ReadyForQuery]
            expect(msgs).toHaveLength(3);

            // First message: MD5 challenge
            expect(msgs[0].type).toBe('R');
            expect(msgs[0].authType).toBe(5);
            expect(msgs[0].salt).toHaveLength(4);

            // Second message: AuthenticationOk
            expect(msgs[1].type).toBe('R');
            expect(msgs[1].authType).toBe(0);

            // Third message: ReadyForQuery
            expect(msgs[2].type).toBe('Z');
            expect(msgs[2].transactionStatus).toBe('I');

            // Verify the session is functional
            const queryMsgs = await client.query('SELECT 1');
            const dataRow = findMsg(queryMsgs, 'D');
            expect(dataRow.values[0]).toBe('1');

            client.destroy();
        });

        test('Should reject wrong password with ErrorResponse 28P01', async () => {
            const client = new PgWireClient(authPort);
            const msgs = await client.connectWithMD5WrongPassword(TEST_USER, 'wrongpassword');

            // msgs: [MD5Challenge, ErrorResponse]
            expect(msgs).toHaveLength(2);

            // First message: MD5 challenge
            expect(msgs[0].type).toBe('R');
            expect(msgs[0].authType).toBe(5);

            // Second message: ErrorResponse with SQLSTATE 28P01
            expect(msgs[1].type).toBe('E');
            expect(msgs[1].errorFields.C).toBe('28P01');

            client.destroy();
        });
    });

    // ======================================================================
    // P1: Should-have tests
    // ======================================================================

    describe('P1: SSL negotiation', () => {
        test('Should deny SSL and proceed with normal startup', async () => {
            const client = new PgWireClient(pgWirePort);
            const { sslResponse, handshake } = await client.connectWithSSL();

            expect(sslResponse).toBe('N');
            expect(handshake[0].type).toBe('R');
            expect(handshake[0].authType).toBe(0);
            expect(handshake[1].type).toBe('Z');

            // Should be fully functional after SSL denial
            const msgs = await client.query('SELECT 1');
            expect(findMsg(msgs, 'D').values[0]).toBe('1');

            client.destroy();
        });
    });

    describe('P1: Transaction status byte', () => {
        test('Should report T after BEGIN and I after COMMIT', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Setup
            await client.query('CREATE TABLE pgwire_txn (id INTEGER)');

            // BEGIN — status should become 'T'
            const beginMsgs = await client.query('BEGIN');
            expect(findMsg(beginMsgs, 'Z').transactionStatus).toBe('T');

            // While in transaction — status should stay 'T'
            const insertMsgs = await client.query('INSERT INTO pgwire_txn VALUES (1)');
            expect(findMsg(insertMsgs, 'Z').transactionStatus).toBe('T');

            // COMMIT — status should revert to 'I'
            const commitMsgs = await client.query('COMMIT');
            expect(findMsg(commitMsgs, 'Z').transactionStatus).toBe('I');

            // Cleanup
            await client.query('DROP TABLE pgwire_txn');
            client.destroy();
        });
    });

    describe('P1: Content validation', () => {
        test('Should return correct column names in RowDescription', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_cols (user_id INTEGER, user_name TEXT, age INTEGER)');
            await client.query("INSERT INTO pgwire_cols VALUES (1, 'Alice', 30)");

            const msgs = await client.query('SELECT user_id, user_name, age FROM pgwire_cols');
            const rowDesc = findMsg(msgs, 'T');

            expect(rowDesc.fieldCount).toBe(3);
            expect(rowDesc.fields).toEqual(['user_id', 'user_name', 'age']);

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow.columnCount).toBe(3);
            expect(dataRow.values).toEqual(['1', 'Alice', '30']);

            await client.query('DROP TABLE pgwire_cols');
            client.destroy();
        });

        test('Should return multiple DataRows for multi-row results', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_rows (id INTEGER, name TEXT)');
            await client.query("INSERT INTO pgwire_rows VALUES (1, 'Alice')");
            await client.query("INSERT INTO pgwire_rows VALUES (2, 'Bob')");
            await client.query("INSERT INTO pgwire_rows VALUES (3, 'Charlie')");

            const msgs = await client.query('SELECT id, name FROM pgwire_rows ORDER BY id');
            const dataRows = findAllMsgs(msgs, 'D');

            expect(dataRows).toHaveLength(3);
            expect(dataRows[0].values).toEqual(['1', 'Alice']);
            expect(dataRows[1].values).toEqual(['2', 'Bob']);
            expect(dataRows[2].values).toEqual(['3', 'Charlie']);

            // CommandComplete tag should reflect row count
            const cmdComplete = findMsg(msgs, 'C');
            expect(cmdComplete.tag).toBe('SELECT 3');

            await client.query('DROP TABLE pgwire_rows');
            client.destroy();
        });
    });

    describe('P1: Error code mapping', () => {
        test('Should map validation errors to SQLSTATE 42601', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Setup a table so the binder can validate column references
            await client.query('CREATE TABLE pgwire_errcode (id INTEGER)');

            // Reference a column that doesn't exist — triggers a ValidationError in the binder
            const msgs = await client.query('SELECT nonexistent_col FROM pgwire_errcode');
            const errorMsg = findMsg(msgs, 'E');
            expect(errorMsg).toBeDefined();
            expect(errorMsg.errorFields.C).toBe('42601');

            await client.query('DROP TABLE pgwire_errcode');
            client.destroy();
        });

        test('Should map parser errors to SQLSTATE XX000', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query('THIS IS NOT SQL AT ALL');
            const errorMsg = findMsg(msgs, 'E');
            expect(errorMsg).toBeDefined();
            expect(errorMsg.errorFields.C).toBe('XX000');

            client.destroy();
        });

        test('Should map division by zero to SQLSTATE 22012', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query('SELECT 1 / 0');
            const errorMsg = findMsg(msgs, 'E');
            expect(errorMsg).toBeDefined();
            expect(errorMsg.errorFields.C).toBe('22012');

            client.destroy();
        });
    });
});
