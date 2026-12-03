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
     * @param {Object<string, string>} extraParams - Additional startup parameters
     * @returns {Promise<object[]>} The messages received during handshake (R, S..., K, Z)
     */
    async connect(user = 'postgres', database = 'relational', extraParams = {}) {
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

            // Collect all startup messages (R, S..., K, Z) until ReadyForQuery
            this._collectUntilReadyForQuery().then((msgs) => {
                clearTimeout(timeout);
                resolve(msgs);
            });
        });
    }

    /**
     * Connects and sends StartupMessage expecting a FATAL ErrorResponse followed by socket close.
     * @param {string} user - Username for the startup message
     * @param {string} database - Database name for the startup message
     * @param {Object<string, string>} extraParams - Additional startup parameters
     * @returns {Promise<{ messages: object[], closed: boolean }>}
     */
    async connectExpectFatal(user = 'postgres', database = 'nonexistent_db', extraParams = {}) {
        return new Promise((resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error('Connect fatal timeout')), 5000);
            const received = [];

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
                while (this.messageQueue.length > 0) {
                    received.push(this.messageQueue.shift());
                }
            });

            this.socket.on('close', () => {
                clearTimeout(timeout);
                resolve({ messages: received, closed: true });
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
                this.socket.write(PgWireClient.buildStartupMessage(user, 'relational'));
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

                // Collect AuthOk + ParameterStatus + BackendKeyData + ReadyForQuery
                this._collectUntilReadyForQuery().then((authMsgs) => {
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
                this.socket.write(PgWireClient.buildStartupMessage(user, 'relational'));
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
                    const handshake = await this._collectUntilReadyForQuery();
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
                    // 18-byte field info starts after the null terminator
                    const infoStart = nullIdx + 1;
                    const typeOid = msg.payload.readUInt32BE(infoStart + 6);
                    const typeLen = msg.payload.readInt16BE(infoStart + 10);
                    const typeMod = msg.payload.readInt32BE(infoStart + 12);
                    offset = infoStart + 18;
                    msg.fields.push({ name, typeOid, typeLen, typeMod });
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
            case '1': { // ParseComplete — no payload fields
                break;
            }
            case '2': { // BindComplete — no payload fields
                break;
            }
            case '3': { // CloseComplete — no payload fields
                break;
            }
            case 'n': { // NoData — no payload fields
                break;
            }
            case 't': { // ParameterDescription
                msg.paramCount = msg.payload.readInt16BE(0);
                msg.paramOids = [];
                let pOff = 2;
                for (let i = 0; i < msg.paramCount; i++) {
                    msg.paramOids.push(msg.payload.readUInt32BE(pOff));
                    pOff += 4;
                }
                break;
            }
            case 'I': { // EmptyQueryResponse — no payload fields
                break;
            }
            case 'S': { // ParameterStatus
                const nullIdx = msg.payload.indexOf(0);
                msg.paramName = msg.payload.toString('utf8', 0, nullIdx);
                const valEnd = msg.payload.indexOf(0, nullIdx + 1);
                msg.paramValue = msg.payload.toString('utf8', nullIdx + 1, valEnd);
                break;
            }
            case 'K': { // BackendKeyData
                msg.processId = msg.payload.readInt32BE(0);
                msg.secretKey = msg.payload.readInt32BE(4);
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

    static buildStartupMessage(user = 'postgres', database = 'relational', extraParams = {}) {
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

    /**
     * Builds a Parse message for the Extended Query protocol.
     * Format: 'P' (int32 length) (string stmtName\0) (string sql\0) (int16 numParamTypes) [(int32 oid)...]
     * @param {string} stmtName - Prepared statement name (empty string for unnamed)
     * @param {string} sql - SQL query with $1, $2, ... placeholders
     * @param {number[]} paramOids - Array of parameter type OIDs (typically empty)
     * @returns {Buffer}
     */
    static buildParseMessage(stmtName = '', sql = '', paramOids = []) {
        const stmtBuf = Buffer.from(stmtName + '\0', 'utf8');
        const sqlBuf = Buffer.from(sql + '\0', 'utf8');
        const paramCountBuf = Buffer.alloc(2);
        paramCountBuf.writeInt16BE(paramOids.length, 0);

        const oidBufs = paramOids.map(oid => {
            const b = Buffer.alloc(4);
            b.writeUInt32BE(oid, 0);
            return b;
        });

        const payloadLen = stmtBuf.length + sqlBuf.length + 2 + (paramOids.length * 4);
        const length = 4 + payloadLen;
        const header = Buffer.alloc(5);
        header.write('P', 0);
        header.writeUInt32BE(length, 1);

        return Buffer.concat([header, stmtBuf, sqlBuf, paramCountBuf, ...oidBufs]);
    }

    /**
     * Builds a Bind message for the Extended Query protocol.
     * Format: 'B' (int32 length) (string portal\0) (string stmt\0)
     *         (int16 numFormatCodes) [(int16 code)...]
     *         (int16 numParams) [(int32 len) (bytes data)]...
     *         (int16 numResultFormatCodes) [(int16 code)...]
     * @param {string} portal - Portal name (empty string for unnamed)
     * @param {string} stmtName - Prepared statement name (empty string for unnamed)
     * @param {(string|null)[]} params - Text-format parameter values
     * @returns {Buffer}
     */
    static buildBindMessage(portal = '', stmtName = '', params = []) {
        const portalBuf = Buffer.from(portal + '\0', 'utf8');
        const stmtBuf = Buffer.from(stmtName + '\0', 'utf8');

        // No parameter format codes (all text by default)
        const formatCodesBuf = Buffer.alloc(2);
        formatCodesBuf.writeInt16BE(0, 0);

        // Parameter values
        const paramCountBuf = Buffer.alloc(2);
        paramCountBuf.writeInt16BE(params.length, 0);

        const paramBufs = params.map(val => {
            if (val === null) {
                const b = Buffer.alloc(4);
                b.writeInt32BE(-1, 0);
                return b;
            }
            const dataBuf = Buffer.from(val, 'utf8');
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeUInt32BE(dataBuf.length, 0);
            return Buffer.concat([lenBuf, dataBuf]);
        });

        // No result format codes (all text)
        const resultFormatBuf = Buffer.alloc(2);
        resultFormatBuf.writeInt16BE(0, 0);

        const payloadParts = [portalBuf, stmtBuf, formatCodesBuf, paramCountBuf, ...paramBufs, resultFormatBuf];
        const payloadLen = payloadParts.reduce((sum, b) => sum + b.length, 0);
        const length = 4 + payloadLen;

        const header = Buffer.alloc(5);
        header.write('B', 0);
        header.writeUInt32BE(length, 1);

        return Buffer.concat([header, ...payloadParts]);
    }

    /**
     * Builds a Bind message with explicit per-parameter format codes (text or binary).
     * Unlike buildBindMessage which assumes all-text, this allows mixing text and binary params.
     * Format: 'B' (int32 length) (string portal\0) (string stmt\0)
     *         (int16 numFormatCodes) [(int16 code)...]
     *         (int16 numParams) [(int32 len) (bytes data)]...
     *         (int16 numResultFormatCodes) [(int16 code)...]
     * @param {string} portal - Portal name (empty string for unnamed)
     * @param {string} stmtName - Prepared statement name (empty string for unnamed)
     * @param {number[]} formatCodes - Per-parameter format codes (0=text, 1=binary)
     * @param {(Buffer|string|null)[]} params - Parameter values as Buffer (binary) or string (text)
     * @returns {Buffer}
     */
    static buildBindMessageBinary(portal = '', stmtName = '', formatCodes = [], params = []) {
        const portalBuf = Buffer.from(portal + '\0', 'utf8');
        const stmtBuf = Buffer.from(stmtName + '\0', 'utf8');

        // Format codes section
        const fcCountBuf = Buffer.alloc(2);
        fcCountBuf.writeInt16BE(formatCodes.length, 0);
        const fcBufs = formatCodes.map(fc => {
            const b = Buffer.alloc(2);
            b.writeInt16BE(fc, 0);
            return b;
        });

        // Parameter values
        const paramCountBuf = Buffer.alloc(2);
        paramCountBuf.writeInt16BE(params.length, 0);

        const paramBufs = params.map(val => {
            if (val === null) {
                const b = Buffer.alloc(4);
                b.writeInt32BE(-1, 0);
                return b;
            }
            const dataBuf = Buffer.isBuffer(val) ? val : Buffer.from(val, 'utf8');
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeUInt32BE(dataBuf.length, 0);
            return Buffer.concat([lenBuf, dataBuf]);
        });

        // No result format codes (all text)
        const resultFormatBuf = Buffer.alloc(2);
        resultFormatBuf.writeInt16BE(0, 0);

        const payloadParts = [portalBuf, stmtBuf, fcCountBuf, ...fcBufs, paramCountBuf, ...paramBufs, resultFormatBuf];
        const payloadLen = payloadParts.reduce((sum, b) => sum + b.length, 0);
        const length = 4 + payloadLen;

        const header = Buffer.alloc(5);
        header.write('B', 0);
        header.writeUInt32BE(length, 1);

        return Buffer.concat([header, ...payloadParts]);
    }

    /**
     * Builds a Describe message for the Extended Query protocol.
     * Format: 'D' (int32 length) (byte type) (string name\0)
     * @param {'S'|'P'} descType - 'S' for statement, 'P' for portal
     * @param {string} name - Name of statement or portal (empty string for unnamed)
     * @returns {Buffer}
     */
    static buildDescribeMessage(descType = 'S', name = '') {
        const nameBuf = Buffer.from(name + '\0', 'utf8');
        const length = 4 + 1 + nameBuf.length;
        const header = Buffer.alloc(5);
        header.write('D', 0);
        header.writeUInt32BE(length, 1);
        const typeBuf = Buffer.from(descType);
        return Buffer.concat([header, typeBuf, nameBuf]);
    }

    /**
     * Builds an Execute message for the Extended Query protocol.
     * Format: 'E' (int32 length) (string portal\0) (int32 maxRows)
     * @param {string} portal - Portal name (empty string for unnamed)
     * @param {number} maxRows - Maximum rows to return (0 = unlimited)
     * @returns {Buffer}
     */
    static buildExecuteMessage(portal = '', maxRows = 0) {
        const portalBuf = Buffer.from(portal + '\0', 'utf8');
        const length = 4 + portalBuf.length + 4;
        const header = Buffer.alloc(5);
        header.write('E', 0);
        header.writeUInt32BE(length, 1);
        const maxRowsBuf = Buffer.alloc(4);
        maxRowsBuf.writeUInt32BE(maxRows, 0);
        return Buffer.concat([header, portalBuf, maxRowsBuf]);
    }

    /**
     * Builds a Sync message for the Extended Query protocol.
     * Format: 'S' (int32 length = 4)
     * @returns {Buffer}
     */
    static buildSyncMessage() {
        const buffer = Buffer.alloc(5);
        buffer.write('S', 0);
        buffer.writeUInt32BE(4, 1);
        return buffer;
    }

    /**
     * Builds a Close message for the Extended Query protocol.
     * Format: 'C' (int32 length) (byte type) (string name\0)
     * @param {'S'|'P'} closeType - 'S' for statement, 'P' for portal
     * @param {string} name - Name of statement or portal (empty string for unnamed)
     * @returns {Buffer}
     */
    static buildCloseMessage(closeType = 'S', name = '') {
        const nameBuf = Buffer.from(name + '\0', 'utf8');
        const length = 4 + 1 + nameBuf.length;
        const header = Buffer.alloc(5);
        // Extended Query Close uses 'C' as the type byte — same as CommandComplete
        // but in context the server never sends Close; only the client does
        header.write('C', 0);
        header.writeUInt32BE(length, 1);
        const typeBuf = Buffer.from(closeType);
        return Buffer.concat([header, typeBuf, nameBuf]);
    }

    /**
     * Builds a Flush message for the Extended Query protocol.
     * Format: 'H' (int32 length = 4)
     * @returns {Buffer}
     */
    static buildFlushMessage() {
        const buffer = Buffer.alloc(5);
        buffer.write('H', 0);
        buffer.writeUInt32BE(4, 1);
        return buffer;
    }

    /**
     * Sends Parse/Bind/Describe(P)/Execute/Sync and collects all responses until ReadyForQuery.
     * Matches the standard PostgreSQL v3 unnamed extended query sequence.
     * @param {string} sql - SQL with $N placeholders
     * @param {(string|null)[]} params - Parameter values
     * @returns {Promise<object[]>} All response messages including Z
     */
    async sendExtendedQuery(sql, params = []) {
        const buf = Buffer.concat([
            PgWireClient.buildParseMessage('', sql),
            PgWireClient.buildBindMessage('', '', params),
            PgWireClient.buildDescribeMessage('P', ''),
            PgWireClient.buildExecuteMessage('', 0),
            PgWireClient.buildSyncMessage()
        ]);

        this.socket.write(buf);
        return this._collectUntilReadyForQuery();
    }

    /**
     * Sends Parse/Bind(binary)/Describe(P)/Execute/Sync and collects all responses until ReadyForQuery.
     * Like sendExtendedQuery but with explicit format codes and binary parameter support.
     * @param {string} sql - SQL with $N placeholders
     * @param {number[]} paramOids - Parameter type OIDs for the Parse message
     * @param {number[]} formatCodes - Per-parameter format codes (0=text, 1=binary)
     * @param {(Buffer|string|null)[]} params - Parameter values
     * @returns {Promise<object[]>} All response messages including Z
     */
    async sendExtendedQueryBinary(sql, paramOids, formatCodes, params) {
        const buf = Buffer.concat([
            PgWireClient.buildParseMessage('', sql, paramOids),
            PgWireClient.buildBindMessageBinary('', '', formatCodes, params),
            PgWireClient.buildDescribeMessage('P', ''),
            PgWireClient.buildExecuteMessage('', 0),
            PgWireClient.buildSyncMessage()
        ]);

        this.socket.write(buf);
        return this._collectUntilReadyForQuery();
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
        test('Should complete startup handshake with AuthOk, ParameterStatus, BackendKeyData, and ReadyForQuery', async () => {
            const client = new PgWireClient(pgWirePort);
            const handshake = await client.connect();

            // First message: AuthenticationOk
            expect(handshake[0].type).toBe('R');
            expect(handshake[0].authType).toBe(0);

            // Last message: ReadyForQuery
            const lastMsg = handshake[handshake.length - 1];
            expect(lastMsg.type).toBe('Z');
            expect(lastMsg.transactionStatus).toBe('I');

            // ParameterStatus messages present with required keys
            const paramMsgs = handshake.filter(m => m.type === 'S');
            const params = Object.fromEntries(paramMsgs.map(m => [m.paramName, m.paramValue]));
            expect(params.server_version).toBe('15.0');
            expect(params.server_encoding).toBe('UTF8');
            expect(params.client_encoding).toBe('UTF8');
            expect(params.integer_datetimes).toBe('on');
            expect(params.standard_conforming_strings).toBe('on');

            // BackendKeyData present with numeric identifiers
            const keyData = handshake.find(m => m.type === 'K');
            expect(keyData).toBeDefined();
            expect(typeof keyData.processId).toBe('number');
            expect(typeof keyData.secretKey).toBe('number');

            client.destroy();
        });

        test('Should send session_authorization matching the connected user', async () => {
            const adminClient = new PgWireClient(pgWirePort);
            await adminClient.connect('postgres', 'relational');
            await adminClient.query('CREATE ROLE myuser LOGIN');

            const client = new PgWireClient(pgWirePort);
            try {
                const handshake = await client.connect('myuser', 'relational');

                const paramMsgs = handshake.filter(m => m.type === 'S');
                const params = Object.fromEntries(paramMsgs.map(m => [m.paramName, m.paramValue]));

                expect(params.session_authorization).toBe('myuser');
                expect(params.application_name).toBe('');
                expect(params.relational_version).toMatch(/^\d+\.\d+\.\d+/);
            } finally {
                client.destroy();
                await adminClient.query('DROP ROLE IF EXISTS myuser').catch(() => {});
                adminClient.destroy();
            }
        });

        test('Should echo application_name from startup params', async () => {
            const client = new PgWireClient(pgWirePort);
            const handshake = await client.connect('postgres', 'relational', { application_name: 'my_app' });

            const paramMsgs = handshake.filter(m => m.type === 'S');
            const params = Object.fromEntries(paramMsgs.map(m => [m.paramName, m.paramValue]));

            expect(params.application_name).toBe('my_app');

            client.destroy();
        });

        test('Should reject non-existent database on startup with FATAL 3D000 and close socket', async () => {
            const client = new PgWireClient(pgWirePort);
            const { messages, closed } = await client.connectExpectFatal('postgres', 'nonexistent_db');

            expect(closed).toBe(true);
            const errorMsg = findMsg(messages, 'E');
            expect(errorMsg).toBeDefined();
            expect(errorMsg.errorFields.S).toBe('FATAL');
            expect(errorMsg.errorFields.C).toBe('3D000');
            expect(errorMsg.errorFields.M).toBe('database "nonexistent_db" does not exist');
            expect(findMsg(messages, 'Z')).toBeUndefined();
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
            authDataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'pgwire-auth-'));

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

        afterAll(async () => {
            if (authServer && authServer.exitCode === null && authServer.signalCode === null) {
                await new Promise((resolve) => {
                    let settled = false;
                    const done = () => {
                        if (settled) return;
                        settled = true;
                        clearTimeout(forceTimer);
                        resolve();
                    };
                    authServer.once('exit', done);
                    authServer.kill();
                    const forceTimer = setTimeout(() => {
                        authServer.kill('SIGKILL');
                        done();
                    }, 3000);
                    forceTimer.unref?.();
                });
            }
            if (authDataDir) fs.rmSync(authDataDir, { recursive: true, force: true, maxRetries: 3, retryDelay: 50 });
        });

        test('Should authenticate with correct MD5 credentials', async () => {
            const client = new PgWireClient(authPort);
            const msgs = await client.connectWithMD5(TEST_USER, TEST_PASSWORD);

            // First message: MD5 challenge
            expect(msgs[0].type).toBe('R');
            expect(msgs[0].authType).toBe(5);
            expect(msgs[0].salt).toHaveLength(4);

            // Second message: AuthenticationOk
            expect(msgs[1].type).toBe('R');
            expect(msgs[1].authType).toBe(0);

            // ParameterStatus messages present
            const paramMsgs = msgs.filter(m => m.type === 'S');
            expect(paramMsgs.length).toBeGreaterThan(0);

            // BackendKeyData present
            expect(msgs.find(m => m.type === 'K')).toBeDefined();

            // Last message: ReadyForQuery
            const lastMsg = msgs[msgs.length - 1];
            expect(lastMsg.type).toBe('Z');
            expect(lastMsg.transactionStatus).toBe('I');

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
            expect(handshake[handshake.length - 1].type).toBe('Z');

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
            expect(rowDesc.fields.map(f => f.name)).toEqual(['user_id', 'user_name', 'age']);
            expect(rowDesc.fields[0].typeOid).toBe(23);  // int4
            expect(rowDesc.fields[1].typeOid).toBe(25);  // text
            expect(rowDesc.fields[2].typeOid).toBe(23);  // int4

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

    describe('P1: Column type OID mapping', () => {
        test('Should report int4 OID (23) for integer literal', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query('SELECT 42');
            const rowDesc = findMsg(msgs, 'T');

            expect(rowDesc.fieldCount).toBe(1);
            expect(rowDesc.fields[0].typeOid).toBe(23);  // int4
            expect(rowDesc.fields[0].typeLen).toBe(4);
            expect(rowDesc.fields[0].typeMod).toBe(-1);

            client.destroy();
        });

        test('Should report text OID (25) for string literal', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query("SELECT 'hello'");
            const rowDesc = findMsg(msgs, 'T');

            expect(rowDesc.fieldCount).toBe(1);
            expect(rowDesc.fields[0].typeOid).toBe(25);  // text

            client.destroy();
        });

        test('Should report bool OID (16) for boolean literal', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query('SELECT true');
            const rowDesc = findMsg(msgs, 'T');

            expect(rowDesc.fieldCount).toBe(1);
            expect(rowDesc.fields[0].typeOid).toBe(16);  // bool
            expect(rowDesc.fields[0].typeLen).toBe(1);

            client.destroy();
        });

        test('Should report correct OIDs for expression results', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query('SELECT 1 + 2');
            const rowDesc = findMsg(msgs, 'T');

            expect(rowDesc.fields[0].typeOid).toBe(23);  // int4 (integer arithmetic)

            client.destroy();
        });

        test('Should report correct OIDs for table column types', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_oid_test (id BIGINT, active BOOLEAN, label VARCHAR, score REAL)');
            await client.query("INSERT INTO pgwire_oid_test VALUES (1, true, 'test', 3.14)");

            const msgs = await client.query('SELECT id, active, label, score FROM pgwire_oid_test');
            const rowDesc = findMsg(msgs, 'T');

            expect(rowDesc.fieldCount).toBe(4);
            expect(rowDesc.fields[0].typeOid).toBe(20);   // int8 (BIGINT)
            expect(rowDesc.fields[0].typeLen).toBe(8);
            expect(rowDesc.fields[1].typeOid).toBe(16);   // bool
            expect(rowDesc.fields[2].typeOid).toBe(1043);  // varchar
            expect(rowDesc.fields[3].typeOid).toBe(700);   // float4 (REAL)
            expect(rowDesc.fields[3].typeLen).toBe(4);

            await client.query('DROP TABLE pgwire_oid_test');
            client.destroy();
        });

        test('Should report correct OIDs via extended query protocol', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.sendExtendedQuery('SELECT 42');
            const rowDesc = findMsg(msgs, 'T');

            expect(rowDesc).toBeDefined();
            expect(rowDesc.fields[0].typeOid).toBe(23);  // int4

            client.destroy();
        });
    });

    describe('P1: Error code mapping', () => {
        test('Should map undefined column errors to SQLSTATE 42703 and constraint errors to 23505/23502', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_errcode (id INTEGER PRIMARY KEY, name TEXT NOT NULL)');
            await client.query("INSERT INTO pgwire_errcode VALUES (1, 'Alice')");

            // Undefined column -> 42703
            const badColMsgs = await client.query('SELECT nonexistent_col FROM pgwire_errcode');
            const badColErr = findMsg(badColMsgs, 'E');
            expect(badColErr).toBeDefined();
            expect(badColErr.errorFields.C).toBe('42703');

            // Duplicate primary key -> 23505
            const dupMsgs = await client.query("INSERT INTO pgwire_errcode VALUES (1, 'Bob')");
            expect(findMsg(dupMsgs, 'E').errorFields.C).toBe('23505');

            // NOT NULL violation -> 23502
            const nullMsgs = await client.query('INSERT INTO pgwire_errcode VALUES (2, NULL)');
            expect(findMsg(nullMsgs, 'E').errorFields.C).toBe('23502');

            // Undefined table -> 42P01
            const badTableMsgs = await client.query('SELECT * FROM pgwire_missing_table');
            expect(findMsg(badTableMsgs, 'E').errorFields.C).toBe('42P01');

            await client.query('DROP TABLE pgwire_errcode');
            client.destroy();
        });

        test('Should map parser errors to SQLSTATE 42601', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.query('THIS IS NOT SQL AT ALL');
            const errorMsg = findMsg(msgs, 'E');
            expect(errorMsg).toBeDefined();
            expect(errorMsg.errorFields.C).toBe('42601');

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

    // ======================================================================
    // P0: Extended Query Protocol
    // ======================================================================

    describe('P0: Extended Query protocol', () => {
        test('Should complete Parse/Bind/Execute/Sync flow for SELECT 1', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.sendExtendedQuery('SELECT 1');
            const types = msgs.map(m => m.type);

            // Expected: 1 (ParseComplete), 2 (BindComplete), T (RowDescription), D (DataRow), C (CommandComplete), Z (ReadyForQuery)
            expect(types).toContain('1');
            expect(types).toContain('2');
            expect(types).toContain('T');
            expect(types).toContain('D');
            expect(types).toContain('C');
            expect(types).toContain('Z');

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow.values[0]).toBe('1');

            client.destroy();
        });

        test('Should execute parameterized query with $1 and $2', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_ext_params (id INTEGER, name TEXT)');
            await client.query("INSERT INTO pgwire_ext_params VALUES (1, 'Alice')");
            await client.query("INSERT INTO pgwire_ext_params VALUES (2, 'Bob')");

            const msgs = await client.sendExtendedQuery(
                'SELECT name FROM pgwire_ext_params WHERE id = $1',
                ['1']
            );

            const types = msgs.map(m => m.type);
            expect(types).toContain('D');

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow.values[0]).toBe('Alice');

            await client.query('DROP TABLE pgwire_ext_params');
            client.destroy();
        });

        test('Should execute DDL through extended protocol', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.sendExtendedQuery('CREATE TABLE pgwire_ext_ddl (id INTEGER, val TEXT)');
            const types = msgs.map(m => m.type);

            expect(types).toContain('1'); // ParseComplete
            expect(types).toContain('2'); // BindComplete
            expect(types).toContain('C'); // CommandComplete
            expect(types).toContain('Z'); // ReadyForQuery

            // Verify table was created by inserting and querying via simple query
            await client.query("INSERT INTO pgwire_ext_ddl VALUES (42, 'test')");
            const selectMsgs = await client.query('SELECT val FROM pgwire_ext_ddl WHERE id = 42');
            const row = findMsg(selectMsgs, 'D');
            expect(row.values[0]).toBe('test');

            await client.query('DROP TABLE pgwire_ext_ddl');
            client.destroy();
        });

        test('Should recover from error via Sync (discard until Sync)', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Send a bad query through extended protocol — nonexistent table
            const errorMsgs = await client.sendExtendedQuery('SELECT * FROM this_table_does_not_exist_ext');
            const errorMsg = findMsg(errorMsgs, 'E');
            expect(errorMsg).toBeDefined();

            // Verify ReadyForQuery was sent after Sync
            const rfq = findMsg(errorMsgs, 'Z');
            expect(rfq).toBeDefined();
            expect(rfq.transactionStatus).toBe('I');

            // Connection should still work — send a valid extended query
            const validMsgs = await client.sendExtendedQuery('SELECT 42');
            const dataRow = findMsg(validMsgs, 'D');
            expect(dataRow.values[0]).toBe('42');

            client.destroy();
        });

        test('Should return ParameterDescription and RowDescription (or NoData for non-row statements) for Describe statement', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Row-returning query: Parse + Describe('S') returns ParameterDescription + RowDescription
            const parseBuf = PgWireClient.buildParseMessage('', 'SELECT $1', []);
            const describeBuf = PgWireClient.buildDescribeMessage('S', '');
            const syncBuf = PgWireClient.buildSyncMessage();

            client.socket.write(Buffer.concat([parseBuf, describeBuf, syncBuf]));
            const msgs = await client._collectUntilReadyForQuery();
            const types = msgs.map(m => m.type);

            expect(types).toContain('1'); // ParseComplete
            expect(types).toContain('t'); // ParameterDescription
            expect(types).toContain('T'); // RowDescription

            const paramDesc = findMsg(msgs, 't');
            expect(paramDesc.paramCount).toBe(1);
            const rowDesc = findMsg(msgs, 'T');
            expect(rowDesc.fieldCount).toBe(1);

            // Non-row-returning statement: Parse + Describe('S') returns ParameterDescription + NoData
            const ddlParse = PgWireClient.buildParseMessage('', 'BEGIN', []);
            client.socket.write(Buffer.concat([ddlParse, describeBuf, syncBuf]));
            const ddlMsgs = await client._collectUntilReadyForQuery();
            const ddlTypes = ddlMsgs.map(m => m.type);

            expect(ddlTypes).toContain('1'); // ParseComplete
            expect(ddlTypes).toContain('t'); // ParameterDescription
            expect(ddlTypes).toContain('n'); // NoData

            client.destroy();
        });

        test('Should return CloseComplete for Close statement', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Parse a statement first
            const parseBuf = PgWireClient.buildParseMessage('', 'SELECT 1', []);
            const closeBuf = PgWireClient.buildCloseMessage('S', '');
            const syncBuf = PgWireClient.buildSyncMessage();

            client.socket.write(Buffer.concat([parseBuf, closeBuf, syncBuf]));
            const msgs = await client._collectUntilReadyForQuery();
            const types = msgs.map(m => m.type);

            expect(types).toContain('1'); // ParseComplete
            expect(types).toContain('3'); // CloseComplete
            expect(types).toContain('Z'); // ReadyForQuery

            client.destroy();
        });

        test('Should handle multiple sequential extended query cycles', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Cycle 1
            const msgs1 = await client.sendExtendedQuery('SELECT 1');
            expect(findMsg(msgs1, 'D').values[0]).toBe('1');
            expect(findMsg(msgs1, 'Z').transactionStatus).toBe('I');

            // Cycle 2
            const msgs2 = await client.sendExtendedQuery('SELECT 2');
            expect(findMsg(msgs2, 'D').values[0]).toBe('2');
            expect(findMsg(msgs2, 'Z').transactionStatus).toBe('I');

            // Cycle 3
            const msgs3 = await client.sendExtendedQuery('SELECT 3');
            expect(findMsg(msgs3, 'D').values[0]).toBe('3');
            expect(findMsg(msgs3, 'Z').transactionStatus).toBe('I');

            client.destroy();
        });

        test('Should mix simple and extended queries on same connection', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Simple query
            const simpleMsgs = await client.query('SELECT 10');
            expect(findMsg(simpleMsgs, 'D').values[0]).toBe('10');

            // Extended query
            const extMsgs = await client.sendExtendedQuery('SELECT 20');
            expect(findMsg(extMsgs, 'D').values[0]).toBe('20');

            // Simple query again
            const simpleMsgs2 = await client.query('SELECT 30');
            expect(findMsg(simpleMsgs2, 'D').values[0]).toBe('30');

            client.destroy();
        });
    });

    describe('P1: Binary format parameters in Extended Query Protocol', () => {
        test('Should deserialize INT4 binary parameter', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // 42 as 4-byte big-endian signed int
            const buf = Buffer.alloc(4);
            buf.writeInt32BE(42, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [23], [1], [buf]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBe('42');

            client.destroy();
        });

        test('Should deserialize INT2 binary parameter', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const buf = Buffer.alloc(2);
            buf.writeInt16BE(7, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [21], [1], [buf]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBe('7');

            client.destroy();
        });

        test('Should deserialize INT8 binary parameter', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const buf = Buffer.alloc(8);
            buf.writeBigInt64BE(9007199254740993n, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [20], [1], [buf]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBe('9007199254740993');

            client.destroy();
        });

        test('Should deserialize FLOAT4 binary parameter', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const buf = Buffer.alloc(4);
            buf.writeFloatBE(3.140000104904175, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [700], [1], [buf]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(parseFloat(dataRow.values[0])).toBeCloseTo(3.14, 1);

            client.destroy();
        });

        test('Should deserialize FLOAT8 binary parameter', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const buf = Buffer.alloc(8);
            buf.writeDoubleBE(3.141592653589793, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [701], [1], [buf]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBe('3.141592653589793');

            client.destroy();
        });

        test('Should deserialize BOOL binary parameter', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const trueBuf = Buffer.from([1]);
            const falseBuf = Buffer.from([0]);

            const msgsTrue = await client.sendExtendedQueryBinary(
                'SELECT $1', [16], [1], [trueBuf]
            );
            expect(findMsg(msgsTrue, 'D').values[0]).toBe('true');

            const msgsFalse = await client.sendExtendedQueryBinary(
                'SELECT $1', [16], [1], [falseBuf]
            );
            expect(findMsg(msgsFalse, 'D').values[0]).toBe('false');

            client.destroy();
        });

        test('Should deserialize TEXT binary parameter as UTF-8', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const textBuf = Buffer.from('hello world', 'utf8');

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [25], [1], [textBuf]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBe('hello world');

            client.destroy();
        });

        test('Should handle mixed format codes (binary and text params)', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // First param: binary INT4, second param: text string
            const intBuf = Buffer.alloc(4);
            intBuf.writeInt32BE(99, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1, $2',
                [23, 25],
                [1, 0],
                [intBuf, 'hello']
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBe('99');
            expect(dataRow.values[1]).toBe('hello');

            client.destroy();
        });

        test('Should apply single format code to all parameters', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Single format code = 1 (binary) applies to both params
            const int1 = Buffer.alloc(4);
            int1.writeInt32BE(10, 0);
            const int2 = Buffer.alloc(4);
            int2.writeInt32BE(20, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1, $2',
                [23, 23],
                [1],
                [int1, int2]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBe('10');
            expect(dataRow.values[1]).toBe('20');

            client.destroy();
        });

        test('Should handle NULL with binary format code', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [23], [1], [null]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBeNull();

            client.destroy();
        });

        test('Should use binary INT4 parameter in a WHERE clause against a real table', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_bin_test (id INTEGER, name TEXT)');
            await client.query("INSERT INTO pgwire_bin_test VALUES (1, 'Alice')");
            await client.query("INSERT INTO pgwire_bin_test VALUES (2, 'Bob')");

            const intBuf = Buffer.alloc(4);
            intBuf.writeInt32BE(2, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT name FROM pgwire_bin_test WHERE id = $1',
                [23], [1], [intBuf]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBe('Bob');

            await client.query('DROP TABLE pgwire_bin_test');
            client.destroy();
        });

        test('Should handle negative INT4 binary parameter', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const buf = Buffer.alloc(4);
            buf.writeInt32BE(-42, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [23], [1], [buf]
            );

            const dataRow = findMsg(msgs, 'D');
            expect(dataRow).toBeDefined();
            expect(dataRow.values[0]).toBe('-42');

            client.destroy();
        });

        test('Should deserialize DATE, TIMESTAMP and TIMESTAMPTZ binary parameters', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Date: 9659 days since 2000-01-01 -> June 12, 2026
            const dateBuf = Buffer.alloc(4);
            dateBuf.writeInt32BE(9659, 0);

            // Timestamp: 834580800000000 microseconds since 2000-01-01 -> 2026-06-12 12:00:00 UTC
            const tsBuf = Buffer.alloc(8);
            tsBuf.writeBigInt64BE(834580800000000n, 0);

            // 1. DATE
            const dateMsgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [1082], [1], [dateBuf]
            );
            const dateRow = findMsg(dateMsgs, 'D');
            expect(dateRow).toBeDefined();
            expect(dateRow.values[0]).toBe('2026-06-12');

            // 2. TIMESTAMP
            const tsMsgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [1114], [1], [tsBuf]
            );
            const tsRow = findMsg(tsMsgs, 'D');
            expect(tsRow).toBeDefined();
            expect(tsRow.values[0]).toBe('2026-06-12 12:00:00');

            // 3. TIMESTAMPTZ
            const tstzMsgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [1184], [1], [tsBuf]
            );
            const tstzRow = findMsg(tstzMsgs, 'D');
            expect(tstzRow).toBeDefined();
            expect(tstzRow.values[0]).toBe('2026-06-12 12:00:00.000Z');

            client.destroy();
        });

        test('Should throw a protocol error when binary parameter has no type OID (OID = 0)', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const buf = Buffer.alloc(4);
            buf.writeInt32BE(42, 0);

            // OID = 0 (unspecified)
            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [0], [1], [buf]
            );

            const errorMsg = findMsg(msgs, 'E');
            expect(errorMsg).toBeDefined();
            expect(errorMsg.errorFields.C).toBe('08P01');
            expect(errorMsg.errorFields.M).toContain('uses binary format but has no type OID');

            client.destroy();
        });

        test('Should throw an error when binary parameter has invalid length', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // INT4 (OID 23) expects 4 bytes, we send 2 bytes
            const badBuf = Buffer.alloc(2);
            badBuf.writeInt16BE(42, 0);

            const msgs = await client.sendExtendedQueryBinary(
                'SELECT $1', [23], [1], [badBuf]
            );

            const errorMsg = findMsg(msgs, 'E');
            expect(errorMsg).toBeDefined();
            expect(errorMsg.errorFields.M).toContain('Invalid INT4 binary parameter: expected 4 bytes, got 2');

            client.destroy();
        });
    });

    describe('PgWire Transaction Command Tags', () => {
        test('Should return correct transaction tags (BEGIN, COMMIT, ROLLBACK) in CommandComplete response', async () => {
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

    describe('PgWire ORM and Client Compatibility', () => {
        test('Should handle SELECT version(), SET, and SHOW commands correctly', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // 1. SELECT version() spoofing
            const versionMsgs = await client.query('SELECT version();');
            const versionRow = findMsg(versionMsgs, 'D');
            expect(versionRow).toBeDefined();
            expect(versionRow.values[0]).toMatch(/^PostgreSQL 15\.0 \(compatible; Relational v\d+\.\d+\.\d+\)$/);

            // 2. SET command via GUC registry
            const setMsgs = await client.query('SET extra_float_digits = 3;');
            const setTag = findMsg(setMsgs, 'C');
            expect(setTag.tag).toBe('SET');

            // 3. SHOW command via GUC registry
            const showMsgs = await client.query('SHOW transaction_isolation;');
            const showRow = findMsg(showMsgs, 'D');
            expect(showRow).toBeDefined();
            expect(showRow.values[0]).toBe('read committed');
            const showTag = findMsg(showMsgs, 'C');
            expect(showTag.tag).toBe('SHOW');

            // 4. EXPLAIN command tag translation
            await client.query('DROP TABLE IF EXISTS pgwire_explain;');
            await client.query('CREATE TABLE pgwire_explain (id INT);');
            const explainMsgs = await client.query('EXPLAIN SELECT id FROM pgwire_explain;');
            const explainTag = findMsg(explainMsgs, 'C');
            expect(explainTag).toBeDefined();
            expect(explainTag.tag).toBe('EXPLAIN');
            await client.query('DROP TABLE pgwire_explain;');

            // 5. SHOW TABLES command tag translation
            const showTablesMsgs = await client.query('SHOW TABLES;');
            const showTablesTag = findMsg(showTablesMsgs, 'C');
            expect(showTablesTag).toBeDefined();
            expect(showTablesTag.tag).toBe('SHOW');

            // 6. Direct engine version check (unified with PG 15.0 reporting)
            const engineVersionMsgs = await client.query("SELECT (version());");
            const engineVersionRow = findMsg(engineVersionMsgs, 'D');
            expect(engineVersionRow).toBeDefined();
            expect(engineVersionRow.values[0]).toMatch(/^PostgreSQL 15\.0 \(compatible; Relational v\d+\.\d+\.\d+\)$/);

            client.destroy();
        });
    });

    describe('PgWire Failed Transaction State (#142)', () => {
        test('Should enter E state on error inside transaction, reject subsequent commands with 25P02, and return to I on ROLLBACK', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_tx_err (id INTEGER PRIMARY KEY, val TEXT NOT NULL)');
            await client.query("INSERT INTO pgwire_tx_err VALUES (1, 'initial')");

            // Start transaction and perform a valid write before failing
            const beginMsgs = await client.query('BEGIN');
            expect(findMsg(beginMsgs, 'Z').transactionStatus).toBe('T');

            const insertOkMsgs = await client.query("INSERT INTO pgwire_tx_err VALUES (2, 'uncommitted')");
            expect(findMsg(insertOkMsgs, 'Z').transactionStatus).toBe('T');

            // Trigger an error (division by zero) inside the transaction
            const errMsgs = await client.query('SELECT 1 / 0');
            expect(findMsg(errMsgs, 'E')).toBeDefined();
            expect(findMsg(errMsgs, 'E').errorFields.C).toBe('22012');
            expect(findMsg(errMsgs, 'Z').transactionStatus).toBe('E');

            // Subsequent commands must fail with SQLSTATE 25P02 and stay in 'E'
            const ignoredSelect = await client.query('SELECT * FROM pgwire_tx_err');
            const ignoredErr = findMsg(ignoredSelect, 'E');
            expect(ignoredErr).toBeDefined();
            expect(ignoredErr.errorFields.C).toBe('25P02');
            expect(ignoredErr.errorFields.M).toBe('current transaction is aborted, commands ignored until end of transaction block');
            expect(findMsg(ignoredSelect, 'Z').transactionStatus).toBe('E');

            // Shortcut queries (SELECT version(), \dn) must also fail with 25P02 in 'E'
            const versionAborted = await client.query('SELECT version()');
            expect(findMsg(versionAborted, 'E').errorFields.C).toBe('25P02');
            expect(findMsg(versionAborted, 'Z').transactionStatus).toBe('E');

            const backslashAborted = await client.query('\\dn');
            expect(findMsg(backslashAborted, 'E').errorFields.C).toBe('25P02');
            expect(findMsg(backslashAborted, 'Z').transactionStatus).toBe('E');

            // ROLLBACK exits 'E', returns ROLLBACK tag and 'I', and discards buffered writes
            const rollbackMsgs = await client.query('ROLLBACK');
            expect(findMsg(rollbackMsgs, 'C').tag).toBe('ROLLBACK');
            expect(findMsg(rollbackMsgs, 'Z').transactionStatus).toBe('I');

            const afterMsgs = await client.query('SELECT id FROM pgwire_tx_err ORDER BY id');
            expect(findAllMsgs(afterMsgs, 'D').map(r => r.values[0])).toEqual(['1']);
            expect(findMsg(afterMsgs, 'Z').transactionStatus).toBe('I');

            await client.query('DROP TABLE pgwire_tx_err');
            client.destroy();
        });

        test('Should treat COMMIT in failed transaction state as ROLLBACK and return ROLLBACK tag with status I', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_tx_commit_fail (id INTEGER PRIMARY KEY, val TEXT NOT NULL)');
            await client.query("INSERT INTO pgwire_tx_commit_fail VALUES (1, 'seed')");

            await client.query('BEGIN');
            await client.query("INSERT INTO pgwire_tx_commit_fail VALUES (2, 'should_rollback')");

            // Trigger constraint error (duplicate PK) inside transaction
            const dupMsgs = await client.query("INSERT INTO pgwire_tx_commit_fail VALUES (1, 'dup')");
            expect(findMsg(dupMsgs, 'E')).toBeDefined();
            expect(findMsg(dupMsgs, 'Z').transactionStatus).toBe('E');

            // COMMIT in aborted transaction rolls back and replies with ROLLBACK command tag
            const commitInFailed = await client.query('COMMIT');
            expect(findMsg(commitInFailed, 'E')).toBeUndefined();
            expect(findMsg(commitInFailed, 'C').tag).toBe('ROLLBACK');
            expect(findMsg(commitInFailed, 'Z').transactionStatus).toBe('I');

            // Verify uncommitted insert (2) was rolled back
            const verifyMsgs = await client.query('SELECT id FROM pgwire_tx_commit_fail ORDER BY id');
            expect(findAllMsgs(verifyMsgs, 'D').map(r => r.values[0])).toEqual(['1']);

            await client.query('DROP TABLE pgwire_tx_commit_fail');
            client.destroy();
        });

        test('Should restore pre-transaction GUCs and search_path when rolling back from E state', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query("SET application_name = 'before_tx'");
            await client.query('BEGIN');
            await client.query("SET application_name = 'during_tx'");

            // Fail inside transaction
            const errMsgs = await client.query('SELECT * FROM missing_tx_table_142');
            expect(findMsg(errMsgs, 'Z').transactionStatus).toBe('E');

            // COMMIT in E state rolls back GUC change too
            const commitMsgs = await client.query('COMMIT');
            expect(findMsg(commitMsgs, 'C').tag).toBe('ROLLBACK');
            expect(findMsg(commitMsgs, 'Z').transactionStatus).toBe('I');

            const showMsgs = await client.query('SHOW application_name');
            expect(findMsg(showMsgs, 'D').values[0]).toBe('before_tx');

            client.destroy();
        });

        test('Should keep ReadyForQuery as I on errors outside a transaction', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            const errMsgs = await client.query('SELECT 1 / 0');
            expect(findMsg(errMsgs, 'E').errorFields.C).toBe('22012');
            expect(findMsg(errMsgs, 'Z').transactionStatus).toBe('I');

            const syntaxErrMsgs = await client.query('NOT VALID SQL');
            expect(findMsg(syntaxErrMsgs, 'E')).toBeDefined();
            expect(findMsg(syntaxErrMsgs, 'Z').transactionStatus).toBe('I');

            client.destroy();
        });

        test('Should enter E state on PhysicalUpdate error inside transaction instead of dropping transaction', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_tx_upd_err (id INTEGER PRIMARY KEY, name TEXT NOT NULL)');
            await client.query("INSERT INTO pgwire_tx_upd_err VALUES (1, 'Alice')");

            await client.query('BEGIN');
            const updErr = await client.query('UPDATE pgwire_tx_upd_err SET name = NULL WHERE id = 1');
            expect(findMsg(updErr, 'E')).toBeDefined();
            expect(findMsg(updErr, 'Z').transactionStatus).toBe('E');

            // Transaction is still open in failed state, not silently dropped
            const nextMsgs = await client.query('SELECT 1');
            expect(findMsg(nextMsgs, 'E').errorFields.C).toBe('25P02');
            expect(findMsg(nextMsgs, 'Z').transactionStatus).toBe('E');

            const rbMsgs = await client.query('ROLLBACK');
            expect(findMsg(rbMsgs, 'Z').transactionStatus).toBe('I');

            await client.query('DROP TABLE pgwire_tx_upd_err');
            client.destroy();
        });

        test('Should track E state consistently across Extended Query protocol', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_ext_tx_err (id INTEGER PRIMARY KEY, val TEXT)');
            await client.query("INSERT INTO pgwire_ext_tx_err VALUES (1, 'ok')");

            // Start transaction via extended query
            const beginMsgs = await client.sendExtendedQuery('BEGIN');
            expect(findMsg(beginMsgs, 'Z').transactionStatus).toBe('T');

            // Bind error (invalid INT4 binary param length) inside transaction must transition to 'E'
            const badBuf = Buffer.alloc(2);
            badBuf.writeInt16BE(7, 0);
            const bindErrMsgs = await client.sendExtendedQueryBinary('SELECT $1', [23], [1], [badBuf]);
            expect(findMsg(bindErrMsgs, 'E')).toBeDefined();
            expect(findMsg(bindErrMsgs, 'Z').transactionStatus).toBe('E');

            // Subsequent extended query is rejected with 25P02 and remains 'E'
            const abortedExt = await client.sendExtendedQuery('SELECT val FROM pgwire_ext_tx_err WHERE id = $1', ['1']);
            expect(findMsg(abortedExt, 'E').errorFields.C).toBe('25P02');
            expect(findMsg(abortedExt, 'Z').transactionStatus).toBe('E');

            // ROLLBACK via extended query returns to 'I'
            const rbExt = await client.sendExtendedQuery('ROLLBACK');
            expect(findMsg(rbExt, 'C').tag).toBe('ROLLBACK');
            expect(findMsg(rbExt, 'Z').transactionStatus).toBe('I');

            // Test Execute error -> COMMIT in E state via extended query
            await client.sendExtendedQuery('BEGIN');
            const execErr = await client.sendExtendedQuery('SELECT 1 / 0');
            expect(findMsg(execErr, 'E').errorFields.C).toBe('22012');
            expect(findMsg(execErr, 'Z').transactionStatus).toBe('E');

            const commitExt = await client.sendExtendedQuery('COMMIT');
            expect(findMsg(commitExt, 'C').tag).toBe('ROLLBACK');
            expect(findMsg(commitExt, 'Z').transactionStatus).toBe('I');

            await client.query('DROP TABLE pgwire_ext_tx_err');
            client.destroy();
        });
    });

    describe('PgWire DML Command Tags (#130)', () => {
        test('Should return INSERT 0 N, UPDATE N, and DELETE N command tags for Simple Query', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_dml_tags (id INTEGER PRIMARY KEY, val INTEGER)');

            // Single-row INSERT
            const ins1 = await client.query('INSERT INTO pgwire_dml_tags VALUES (1, 10)');
            expect(findMsg(ins1, 'C').tag).toBe('INSERT 0 1');

            // Multi-row INSERT
            const ins3 = await client.query('INSERT INTO pgwire_dml_tags VALUES (2, 20), (3, 30), (4, 40)');
            expect(findMsg(ins3, 'C').tag).toBe('INSERT 0 3');

            // Transactional INSERT
            await client.query('BEGIN');
            const insTx = await client.query('INSERT INTO pgwire_dml_tags VALUES (5, 50), (6, 60)');
            expect(findMsg(insTx, 'C').tag).toBe('INSERT 0 2');
            await client.query('COMMIT');

            // UPDATE matching 0 rows
            const upd0 = await client.query('UPDATE pgwire_dml_tags SET val = 0 WHERE id = 999');
            expect(findMsg(upd0, 'C').tag).toBe('UPDATE 0');

            // UPDATE matching 2 rows
            const upd2 = await client.query('UPDATE pgwire_dml_tags SET val = val + 1 WHERE id <= 2');
            expect(findMsg(upd2, 'C').tag).toBe('UPDATE 2');

            // UPDATE ... RETURNING preserves rows and UPDATE N tag
            const updRet = await client.query('UPDATE pgwire_dml_tags SET val = 99 WHERE id >= 5 RETURNING id, val');
            expect(findMsg(updRet, 'T')).toBeDefined();
            expect(findAllMsgs(updRet, 'D')).toHaveLength(2);
            expect(findMsg(updRet, 'C').tag).toBe('UPDATE 2');

            // DELETE matching 0 rows
            const del0 = await client.query('DELETE FROM pgwire_dml_tags WHERE id = 999');
            expect(findMsg(del0, 'C').tag).toBe('DELETE 0');

            // DELETE ... RETURNING preserves rows and DELETE N tag
            const delRet = await client.query('DELETE FROM pgwire_dml_tags WHERE id >= 5 RETURNING id');
            expect(findMsg(delRet, 'T')).toBeDefined();
            expect(findAllMsgs(delRet, 'D')).toHaveLength(2);
            expect(findMsg(delRet, 'C').tag).toBe('DELETE 2');

            // DELETE without RETURNING
            const del4 = await client.query('DELETE FROM pgwire_dml_tags');
            expect(findMsg(del4, 'C').tag).toBe('DELETE 4');

            await client.query('DROP TABLE pgwire_dml_tags');
            client.destroy();
        });

        test('Should return INSERT 0 N, UPDATE N, and DELETE N command tags for Extended Query', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            await client.query('CREATE TABLE pgwire_ext_dml_tags (id INTEGER PRIMARY KEY, val TEXT)');

            const insMsgs = await client.sendExtendedQuery(
                'INSERT INTO pgwire_ext_dml_tags VALUES ($1, $2), ($3, $4)',
                ['1', 'a', '2', 'b']
            );
            expect(findMsg(insMsgs, 'C').tag).toBe('INSERT 0 2');

            const updMsgs = await client.sendExtendedQuery(
                'UPDATE pgwire_ext_dml_tags SET val = $1 WHERE id = $2 RETURNING id, val',
                ['updated', '1']
            );
            expect(findAllMsgs(updMsgs, 'D')).toHaveLength(1);
            expect(findMsg(updMsgs, 'C').tag).toBe('UPDATE 1');

            const delMsgs = await client.sendExtendedQuery(
                'DELETE FROM pgwire_ext_dml_tags WHERE id <= $1',
                ['2']
            );
            expect(findMsg(delMsgs, 'C').tag).toBe('DELETE 2');

            await client.query('DROP TABLE pgwire_ext_dml_tags');
            client.destroy();
        });
    });

    describe('Column Name Metadata, Empty SELECT, and EXPLAIN ANALYZE', () => {
        test('Should return exact RowDescription column names for aliases, wildcards, DML RETURNING, and introspection commands', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Aliases and duplicate output column names
            const aliasMsgs = await client.query('SELECT 1 AS col_1, 2 AS col_2;');
            expect(findMsg(aliasMsgs, 'T').fields.map(f => f.name)).toEqual(['col_1', 'col_2']);

            await client.query('DROP TABLE IF EXISTS colmeta_t1;');
            await client.query('DROP TABLE IF EXISTS colmeta_t2;');
            await client.query('DROP TABLE IF EXISTS colmeta_empty;');
            await client.query('CREATE TABLE colmeta_t1 (a INTEGER PRIMARY KEY, b INTEGER, name TEXT);');
            await client.query("INSERT INTO colmeta_t1 VALUES (1, 2, 'Alice');");
            await client.query('CREATE TABLE colmeta_t2 (b INTEGER, c INTEGER);');
            await client.query('INSERT INTO colmeta_t2 VALUES (1, 100);');
            await client.query('CREATE TABLE colmeta_empty (x INTEGER, y INTEGER);');

            const dupColMsgs = await client.query('SELECT a AS a, a, 6 AS a FROM colmeta_t1;');
            expect(findMsg(dupColMsgs, 'T').fields.map(f => f.name)).toEqual(['a', 'a', 'a']);

            // Wildcards (SELECT *, mixed *, table.*, alias.*, JOIN table.*, and empty table SELECT *)
            const starMsgs = await client.query('SELECT * FROM colmeta_t1;');
            expect(findMsg(starMsgs, 'T').fields.map(f => f.name)).toEqual(['a', 'b', 'name']);

            const mixedStarMsgs = await client.query('SELECT *, 100 AS extra FROM colmeta_t1;');
            expect(findMsg(mixedStarMsgs, 'T').fields.map(f => f.name)).toEqual(['a', 'b', 'name', 'extra']);

            const qualStarMsgs = await client.query('SELECT colmeta_t1.* FROM colmeta_t1;');
            expect(findMsg(qualStarMsgs, 'T').fields.map(f => f.name)).toEqual(['a', 'b', 'name']);

            const aliasStarMsgs = await client.query('SELECT src.* FROM colmeta_t1 AS src;');
            expect(findMsg(aliasStarMsgs, 'T').fields.map(f => f.name)).toEqual(['a', 'b', 'name']);

            const joinStarMsgs = await client.query('SELECT colmeta_t1.*, colmeta_t2.c FROM colmeta_t1 INNER JOIN colmeta_t2 ON colmeta_t1.a = colmeta_t2.b;');
            expect(findMsg(joinStarMsgs, 'T').fields.map(f => f.name)).toEqual(['a', 'b', 'name', 'c']);

            const emptyStarMsgs = await client.query('SELECT * FROM colmeta_empty;');
            expect(findMsg(emptyStarMsgs, 'T').fields.map(f => f.name)).toEqual(['x', 'y']);
            expect(findAllMsgs(emptyStarMsgs, 'D')).toHaveLength(0);

            // UPDATE and DELETE RETURNING column names
            const updRetMsgs = await client.query('UPDATE colmeta_t1 SET b = b + 1 WHERE a = 1 RETURNING a AS id, b AS new_age, name;');
            expect(findMsg(updRetMsgs, 'T').fields.map(f => f.name)).toEqual(['id', 'new_age', 'name']);

            const delRetMsgs = await client.query('DELETE FROM colmeta_t1 WHERE a = 1 RETURNING a AS id, b * 2 AS doubled_value;');
            expect(findMsg(delRetMsgs, 'T').fields.map(f => f.name)).toEqual(['id', 'doubled_value']);

            // Introspection & stats command column headers
            await client.query('CREATE INDEX idx_colmeta_b ON colmeta_t1 (b);');
            await client.query('ANALYZE colmeta_t1;');

            const showColsMsgs = await client.query('SHOW COLUMNS FROM colmeta_t1;');
            expect(findMsg(showColsMsgs, 'T').fields.map(f => f.name)).toEqual([
                'ordinal_position', 'column_name', 'data_type', 'is_not_null', 'is_primary_key'
            ]);

            const showIdxMsgs = await client.query('SHOW INDEXES FROM colmeta_t1;');
            expect(findMsg(showIdxMsgs, 'T').fields.map(f => f.name)).toEqual([
                'index_name', 'table_name', 'columns', 'is_unique'
            ]);

            const showConsMsgs = await client.query('SHOW CONSTRAINTS FROM colmeta_t1;');
            expect(findMsg(showConsMsgs, 'T').fields.map(f => f.name)).toEqual([
                'constraint_name', 'table_name', 'constraint_type', 'columns'
            ]);

            const descMsgs = await client.query('DESCRIBE colmeta_t1;');
            expect(findMsg(descMsgs, 'T').fields.map(f => f.name)).toEqual([
                'column_name', 'data_type', 'is_not_null', 'constraints', 'indexes'
            ]);

            const tableStatsMsgs = await client.query('SHOW TABLE STATS colmeta_t1;');
            expect(findMsg(tableStatsMsgs, 'T').fields.map(f => f.name)).toEqual(['row_count']);

            const colStatsMsgs = await client.query('SHOW COLUMN STATS colmeta_t1;');
            expect(findMsg(colStatsMsgs, 'T').fields.map(f => f.name)).toEqual([
                'column_name', 'null_frac', 'n_distinct', 'histogram_bounds'
            ]);

            await client.query('DROP TABLE IF EXISTS colmeta_t1;');
            await client.query('DROP TABLE IF EXISTS colmeta_t2;');
            await client.query('DROP TABLE IF EXISTS colmeta_empty;');
            client.destroy();
        });

        test('Should support empty SELECT; and EXPLAIN ANALYZE with actual row counts', async () => {
            const client = new PgWireClient(pgWirePort);
            await client.connect();

            // Empty SELECT; yields 0 fields
            const emptySelectMsgs = await client.query('SELECT;');
            const emptyDesc = findMsg(emptySelectMsgs, 'T');
            expect(emptyDesc).toBeDefined();
            expect(emptyDesc.fieldCount).toBe(0);
            expect(emptyDesc.fields).toEqual([]);
            expect(findMsg(emptySelectMsgs, 'E')).toBeUndefined();

            // EXPLAIN ANALYZE actual row counts and plan operators
            await client.query('DROP TABLE IF EXISTS explain_analyze_t1;');
            await client.query('CREATE TABLE explain_analyze_t1 (id INTEGER, name TEXT);');
            await client.query("INSERT INTO explain_analyze_t1 VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol');");

            const eaAllMsgs = await client.query('EXPLAIN ANALYZE SELECT id, name FROM explain_analyze_t1;');
            const eaAllLines = findAllMsgs(eaAllMsgs, 'D').map(d => d.values[0]).join('\n');
            expect(findMsg(eaAllMsgs, 'T').fields.map(f => f.name)).toEqual(['QUERY PLAN']);
            expect(eaAllLines).toContain('actual rows=3');
            expect(eaAllLines).toContain('SeqScan');
            expect(eaAllLines).toContain('Project');

            const eaFilterMsgs = await client.query('EXPLAIN ANALYZE SELECT id FROM explain_analyze_t1 WHERE id > 1;');
            const eaFilterLines = findAllMsgs(eaFilterMsgs, 'D').map(d => d.values[0]).join('\n');
            expect(eaFilterLines).toContain('actual rows=2');
            expect(eaFilterLines).toContain('Filter');
            expect(eaFilterLines).toContain('SeqScan');

            await client.query('DROP TABLE IF EXISTS explain_analyze_t1;');
            client.destroy();
        });
    });
});
