import { createRequire } from 'node:module';
import crypto from 'node:crypto';
import { MessageBuilder } from './MessageBuilder.js';
import { resolveFieldDescriptor } from './PgTypeOids.js';
import { readBinaryParam } from './BinaryParamReader.js';
import { GucRegistry } from '../../execution-engine/GucRegistry.js';
import { getDatabaseManager, cleanupSession, releaseTransactionSnapshot } from '../../execution-engine/index.js';

const require = createRequire(import.meta.url);
const { version: RELATIONAL_VERSION } = require('../../package.json');

const STATE_STARTUP = 0;
const STATE_AWAITING_AUTH = 1;
const STATE_AUTHENTICATED = 2;
const STATE_READY = 3;

/**
 * Resolves the format code for a specific parameter index according to
 * the PostgreSQL Bind message semantics:
 *   0 codes → all text (format 0)
 *   1 code  → that code applies to every parameter
 *   N codes → one code per parameter
 * @param {number[]} formatCodes - Format codes from the Bind message
 * @param {number} paramIndex - Zero-based parameter index
 * @returns {number} 0 for text, 1 for binary
 */
function resolveParamFormatCode(formatCodes, paramIndex) {
    if (formatCodes.length === 0) return 0;
    if (formatCodes.length === 1) return formatCodes[0];
    return formatCodes[paramIndex] ?? 0;
}

export class ProtocolHandler {
    /**
     * @param {import('net').Socket} socket 
     * @param {(query: string, proxyCallback: (err, result) => void) => void} onQueryHandler 
     * @param {{ transaction: object|null, searchPath?: string[] }} session - Shared session state for this connection
     * @param {import('./Authenticator.js').Authenticator|null} authenticator - Null for trust mode
     */
    constructor(socket, onQueryHandler, session, authenticator = null) {
        this.socket = socket;
        this.onQueryHandler = onQueryHandler;
        this.session = session;
        if (this.session) {
            if (!Array.isArray(this.session.searchPath)) {
                this.session.searchPath = ['public'];
            }
            if (this.session.trackFailedTransaction === undefined) {
                this.session.trackFailedTransaction = true;
            }
        }
        this.authenticator = authenticator;
        this.state = STATE_STARTUP;
        this.buffer = Buffer.alloc(0);
        this.startupParams = {};
        this.authSalt = null;

        /** @type {Map<string, { sql: string, paramCount: number, paramOids: number[] }>} */
        this.preparedStatements = new Map();
        /** @type {Map<string, { sql: string, params: string[] }>} */
        this.portals = new Map();
        this.discardUntilSync = false;
        this.pendingExecute = false;

        this.socket.on('data', this.handleData.bind(this));
        this.socket.on('error', (err) => {
            console.error(`Socket error from pgwire handler: ${err.message}`);
        });
    }

    /**
     * Derives the ReadyForQuery status byte from current session state.
     * 'I' = idle (no transaction), 'T' = in transaction, 'E' = failed transaction.
     * @returns {string}
     */
    getTransactionStatus() {
        if (!this.session || !this.session.transaction) return 'I';
        if (this.session.transaction.failed) return 'E';
        return 'T';
    }

    /**
     * Marks an active transaction as failed so ReadyForQuery reports 'E'
     * until the client ends the transaction block.
     */
    markTransactionFailed() {
        if (this.session?.transaction) {
            releaseTransactionSnapshot(this.session.transaction);
            this.session.transaction.failed = true;
        }
    }

    /**
     * Parses null-terminated key-value pairs from a StartupMessage payload.
     * The pairs start after the 8-byte header (length + protocol version).
     * @param {Buffer} payload - The full startup message including length and version
     * @returns {Object<string, string>} Parsed parameters (e.g. { user: 'postgres', database: 'test' })
     */
    parseStartupParams(payload) {
        const params = {};
        let offset = 8;
        while (offset < payload.length) {
            const keyEnd = payload.indexOf(0, offset);
            if (keyEnd === -1 || keyEnd === offset) break;
            const key = payload.toString('utf8', offset, keyEnd);
            offset = keyEnd + 1;

            const valEnd = payload.indexOf(0, offset);
            if (valEnd === -1) break;
            const value = payload.toString('utf8', offset, valEnd);
            offset = valEnd + 1;

            params[key] = value;
        }
        return params;
    }

    handleData(data) {
        this.buffer = Buffer.concat([this.buffer, data]);

        while (true) {
            try {
                if (this.state === STATE_STARTUP) {
                    if (this.buffer.length < 4) return;

                    const length = this.buffer.readUInt32BE(0);
                    // Deny bounds attacks: Length cannot be smaller than 8 (4 for length + 4 for protocol version)
                    if (length < 8) {
                        console.error('PGWire: Client specified an invalid startup length.');
                        this.socket.end();
                        return;
                    }
                    if (length > 16 * 1024 * 1024) { // Max 16MB frame
                        console.error('PGWire: Payload exceeds max bounds.');
                        this.socket.end();
                        return;
                    }

                    if (this.buffer.length < length) return; // Wait for more data

                    const payload = this.buffer.subarray(0, length);
                    this.buffer = this.buffer.subarray(length);

                    const protocolVersion = payload.readUInt32BE(4);
                    
                    // SSL Request (1234 in high 16 bits, 5679 in low 16 bits -> 80877103)
                    if (protocolVersion === 80877103) {
                        console.log('PGWire: SSL connection requested, denying.');
                        this.socket.write(Buffer.from('N')); // Deny SSL
                        // Stay in startup state to handle subsequent actual startup message
                        continue;
                    }

                    this.startupParams = this.parseStartupParams(payload);
                    console.log(`PGWire: StartupMessage received (Protocol version: ${protocolVersion})`);

                    if (this.authenticator) {
                        this.authSalt = this.authenticator.generateSalt();
                        this.socket.write(this.authenticator.buildMD5Challenge(this.authSalt));
                        this.state = STATE_AWAITING_AUTH;
                    } else {
                        // Trust mode — no authentication required
                        if (!this.completeStartup()) {
                            return;
                        }
                    }
                } else if (this.state === STATE_AWAITING_AUTH) {
                    // Expecting a PasswordMessage: type(1) + length(4) + payload
                    if (this.buffer.length < 5) return;

                    const type = String.fromCharCode(this.buffer[0]);
                    const length = this.buffer.readUInt32BE(1);

                    if (type !== 'p') {
                        console.error(`PGWire: Expected PasswordMessage ('p'), got '${type}' during auth.`);
                        this.socket.write(MessageBuilder.errorResponse('FATAL', '08P01', 'Expected password response'));
                        this.socket.end();
                        return;
                    }

                    if (length < 4 || length > 16 * 1024 * 1024) {
                        console.error('PGWire: Invalid PasswordMessage length.');
                        this.socket.end();
                        return;
                    }

                    if (this.buffer.length < 1 + length) return; // Wait for more data

                    const payload = this.buffer.subarray(5, 1 + length);
                    this.buffer = this.buffer.subarray(1 + length);

                    // Password payload is a null-terminated string
                    const clientHash = payload.toString('utf8', 0, payload.length - 1);
                    const username = this.startupParams.user || '';

                    if (this.authenticator.verifyMD5Response(this.authSalt, username, clientHash)) {
                        console.log('PGWire: MD5 authentication successful.');
                        if (!this.completeStartup()) {
                            return;
                        }
                    } else {
                        console.error('PGWire: MD5 authentication failed.');
                        this.socket.write(MessageBuilder.errorResponse('FATAL', '28P01', 'password authentication failed for user "' + username + '"'));
                        this.socket.end();
                        return;
                    }
                } else {
                    // Defer message processing while an Execute callback is in flight
                    if (this.pendingExecute) return;

                    // In Ready state, we read standard messages (Type: 1 byte, Length: 4 bytes)
                    if (this.buffer.length < 5) return;

                    const type = String.fromCharCode(this.buffer[0]);
                    const length = this.buffer.readUInt32BE(1);
                    if (length < 4 || length > 16 * 1024 * 1024) {
                        console.error('PGWire: Client specified invalid message length.');
                        this.socket.end();
                        return;
                    }
                    
                    if (this.buffer.length < 1 + length) return;

                    const payload = this.buffer.subarray(5, 1 + length);
                    this.buffer = this.buffer.subarray(1 + length);

                    this.handleMessage(type, payload);
                }
            } catch (err) {
                console.error(`PGWire: Frame evaluation fault: ${err.message}`);
                this.socket.end();
                return;
            }
        }
    }

    /**
     * Validates and resolves the target database from StartupMessage parameters.
     * Rejects explicit non-existent database names with FATAL SQLSTATE 3D000 and closes the socket.
     * When database is omitted or empty, uses `startupParams.user` if a matching database exists,
     * otherwise defaults to `'relational'`.
     * @returns {string|null} Resolved database name, or null if rejected
     */
    resolveStartupDatabase() {
        const dbManager = getDatabaseManager();
        const requestedDb = this.startupParams.database;

        if (requestedDb !== undefined && requestedDb !== '') {
            if (!dbManager.hasDatabase(requestedDb)) {
                console.error(`PGWire: Requested database "${requestedDb}" does not exist.`);
                this.socket.write(
                    MessageBuilder.errorResponse('FATAL', '3D000', `database "${requestedDb}" does not exist`)
                );
                this.socket.end();
                return null;
            }
            return requestedDb;
        }

        // PostgreSQL defaults omitted database to the user name when a matching database exists
        const startupUser = this.startupParams.user;
        if (startupUser && dbManager.hasDatabase(startupUser)) {
            return startupUser;
        }
        return 'relational';
    }

    /**
     * Completes startup after authentication succeeds (or in trust mode): validates the target
     * database, sends AuthenticationOk, startup ParameterStatus messages, BackendKeyData, and
     * ReadyForQuery.
     * @returns {boolean} True when startup succeeded; false when connection was rejected and closed
     */
    completeStartup() {
        const targetDb = this.resolveStartupDatabase();
        if (targetDb === null) {
            return false;
        }
        if (this.session) {
            this.session.currentDatabase = targetDb;
        }
        this.state = STATE_AUTHENTICATED;
        this.socket.write(MessageBuilder.authenticationOk());
        this.sendStartupMessages();
        this.state = STATE_READY;
        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
        return true;
    }

    /**
     * Sends ParameterStatus and BackendKeyData messages between AuthenticationOk
     * and ReadyForQuery, informing the client about server configuration.
     */
    sendStartupMessages() {
        if (this.session && !this.session.currentDatabase) {
            this.session.currentDatabase = 'relational';
        }
        const gucs = GucRegistry.ensureSession(this.session);
        if (this.startupParams.user) {
            try {
                gucs.setInternal('session_authorization', this.startupParams.user);
            } catch {
                // Ignore invalid startup user length/characters
            }
        }
        if (this.startupParams.application_name) {
            try {
                gucs.set('application_name', this.startupParams.application_name);
            } catch {
                // Ignore invalid startup application_name
            }
        }
        if (this.startupParams.client_encoding) {
            try {
                gucs.set('client_encoding', this.startupParams.client_encoding);
            } catch {
                // Ignore unsupported startup client_encoding to preserve connection handshake
            }
        }

        const ps = (name, value) => this.socket.write(MessageBuilder.parameterStatus(name, value));

        // PG version 9.0: lowest baseline all modern clients handle without
        // attempting features this server doesn't implement
        ps('server_version', gucs.get('server_version'));
        ps('server_encoding', gucs.get('server_encoding'));
        ps('client_encoding', gucs.get('client_encoding'));
        ps('integer_datetimes', gucs.get('integer_datetimes'));
        ps('standard_conforming_strings', gucs.get('standard_conforming_strings'));
        ps('is_superuser', gucs.get('is_superuser'));
        ps('session_authorization', gucs.get('session_authorization'));
        ps('application_name', gucs.get('application_name'));
        ps('relational_version', RELATIONAL_VERSION);

        const secretKey = crypto.randomInt(0, 2 ** 31);
        this.socket.write(MessageBuilder.backendKeyData(process.pid, secretKey));
    }

    handleMessage(type, payload) {
        // Extended Query error recovery: discard all messages until Sync
        if (this.discardUntilSync && type !== 'S') {
            return;
        }

        switch (type) {
            case 'Q': {
                // Simple Query: the payload must be a null-terminated string
                if (payload.length === 0 || payload[payload.length - 1] !== 0) {
                    this.markTransactionFailed();
                    this.socket.write(MessageBuilder.errorResponse('ERROR', '08P01', 'Query message missing null terminator'));
                    this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                    break;
                }
                const query = payload.toString('utf8', 0, payload.length - 1);
                console.log(`PGWire Query: ${query}`);
                
                try {
                    this.onQueryHandler(query, (error, result) => {
                        if (error) {
                            const errCode = error.code || 'XX000';
                            this.socket.write(MessageBuilder.errorResponse('ERROR', errCode, error.message));
                            this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                        } else {
                            // Process result
                            this.sendResult(result);
                        }
                    });
                } catch (e) {
                    console.error('Unhandled query error:', e);
                    this.markTransactionFailed();
                    this.socket.write(MessageBuilder.errorResponse('ERROR', 'XX000', e.message || 'Internal server error'));
                    this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                }
                break;
            }
            case 'P': {
                this.handleParse(payload);
                break;
            }
            case 'B': {
                this.handleBind(payload);
                break;
            }
            case 'D': {
                this.handleDescribe(payload);
                break;
            }
            case 'E': {
                this.handleExecute(payload);
                break;
            }
            case 'S': {
                this.handleSync();
                break;
            }
            case 'C': {
                this.handleClose(payload);
                break;
            }
            case 'H': {
                // Flush: Node.js socket.write pushes data immediately, no buffering to flush
                break;
            }
            case 'X': {
                // Terminate
                cleanupSession(this.session);
                console.log('PGWire: Terminate requested');
                this.socket.end();
                break;
            }
            default:
                console.warn(`PGWire: Unhandled message type ${type}`);
                this.socket.write(MessageBuilder.errorResponse('ERROR', '0A000', `Unsupported protocol message type: ${type}`));
                this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                break;
        }
    }

    /**
     * Reads a null-terminated string from a buffer at the given offset.
     * @param {Buffer} buf
     * @param {number} offset
     * @returns {{ value: string, nextOffset: number }}
     */
    readCString(buf, offset) {
        const nullIdx = buf.indexOf(0, offset);
        if (nullIdx === -1) {
            return { value: buf.toString('utf8', offset), nextOffset: buf.length };
        }
        return { value: buf.toString('utf8', offset, nullIdx), nextOffset: nullIdx + 1 };
    }

    /**
     * Handles Parse message: stores a prepared statement (SQL + param count).
     * Format: (string stmtName\0) (string sql\0) (int16 numParamTypes) (int32 paramOid)...
     * @param {Buffer} payload
     */
    handleParse(payload) {
        try {
            let offset = 0;

            const stmtName = this.readCString(payload, offset);
            offset = stmtName.nextOffset;

            const sql = this.readCString(payload, offset);
            offset = sql.nextOffset;

            let paramCount = 0;
            const paramOids = [];
            if (offset + 2 <= payload.length) {
                paramCount = payload.readInt16BE(offset);
                offset += 2;
                for (let i = 0; i < paramCount; i++) {
                    paramOids.push(payload.readUInt32BE(offset));
                    offset += 4;
                }
            }

            // Count $N placeholders in the SQL to determine actual param count
            // when the client didn't specify types explicitly
            const placeholderCount = this.countParameters(sql.value);
            const effectiveParamCount = Math.max(paramCount, placeholderCount);

            this.preparedStatements.set(stmtName.value, {
                sql: sql.value,
                paramCount: effectiveParamCount,
                paramOids
            });

            this.socket.write(MessageBuilder.parseComplete());
        } catch (err) {
            console.error('PGWire Parse error:', err.message);
            this.markTransactionFailed();
            this.discardUntilSync = true;
            this.socket.write(MessageBuilder.errorResponse('ERROR', 'XX000', err.message));
        }
    }

    /**
     * Counts the highest $N parameter index referenced in a SQL string.
     * @param {string} sql
     * @returns {number}
     */
    countParameters(sql) {
        let max = 0;
        const regex = /\$(\d+)/g;
        let match;
        while ((match = regex.exec(sql)) !== null) {
            const idx = parseInt(match[1], 10);
            if (idx > max) max = idx;
        }
        return max;
    }

    /**
     * Handles Bind message: substitutes parameters into SQL and creates a portal.
     * Format: (string portalName\0) (string stmtName\0)
     *         (int16 numFormatCodes) (int16 formatCode)...
     *         (int16 numParams) (int32 paramLen, bytes paramData)...
     *         (int16 numResultFormatCodes) (int16 formatCode)...
     * @param {Buffer} payload
     */
    handleBind(payload) {
        try {
            let offset = 0;

            const portalName = this.readCString(payload, offset);
            offset = portalName.nextOffset;

            const stmtName = this.readCString(payload, offset);
            offset = stmtName.nextOffset;

            const stmt = this.preparedStatements.get(stmtName.value);
            if (!stmt) {
                throw new Error(`Prepared statement "${stmtName.value}" does not exist`);
            }

            // Read parameter format codes per PG spec:
            // 0 codes → all text, 1 code → applies to all, N codes → per-parameter
            let numFormatCodes = 0;
            if (offset + 2 <= payload.length) {
                numFormatCodes = payload.readInt16BE(offset);
                offset += 2;
            }
            const formatCodes = [];
            for (let i = 0; i < numFormatCodes; i++) {
                formatCodes.push(payload.readInt16BE(offset));
                offset += 2;
            }

            // Read parameter values
            const params = [];
            let numParams = 0;
            if (offset + 2 <= payload.length) {
                numParams = payload.readInt16BE(offset);
                offset += 2;
            }

            for (let i = 0; i < numParams; i++) {
                if (offset + 4 > payload.length) break;
                const paramLen = payload.readInt32BE(offset);
                offset += 4;

                if (paramLen === -1) {
                    params.push(null);
                } else {
                    const fc = resolveParamFormatCode(formatCodes, i);
                    let paramValue;
                    if (fc === 1) {
                        const oid = stmt.paramOids?.[i] ?? 0;
                        if (oid === 0) {
                            const err = new Error(
                                `Parameter $${i + 1} uses binary format but has no type OID; ` +
                                'specify parameter types in the Parse message'
                            );
                            err.code = '08P01';
                            throw err;
                        }
                        paramValue = readBinaryParam(
                            payload.subarray(offset, offset + paramLen), oid
                        );
                    } else {
                        paramValue = payload.toString('utf8', offset, offset + paramLen);
                    }
                    offset += paramLen;
                    params.push(paramValue);
                }
            }

            // Substitute $N placeholders with actual parameter values
            const boundSql = this.substituteParameters(stmt.sql, params);

            this.portals.set(portalName.value, {
                sql: boundSql,
                params
            });

            this.socket.write(MessageBuilder.bindComplete());
        } catch (err) {
            console.error('PGWire Bind error:', err.message);
            this.markTransactionFailed();
            this.discardUntilSync = true;
            const errCode = err.code || 'XX000';
            this.socket.write(MessageBuilder.errorResponse('ERROR', errCode, err.message));
        }
    }

    /**
     * Replaces $N placeholders with parameter values using proper SQL quoting.
     * Replaces in reverse order ($10 before $1) to avoid partial matches.
     * @param {string} sql - SQL string with $1, $2, ... placeholders
     * @param {(string|null)[]} params - Parameter values (null for SQL NULL)
     * @returns {string} SQL with parameters substituted
     */
    substituteParameters(sql, params) {
        if (params.length === 0) return sql;

        let result = sql;
        // Replace in reverse order so $10 is replaced before $1
        for (let i = params.length; i >= 1; i--) {
            const placeholder = '$' + i;
            const value = params[i - 1];

            if (value === null) {
                result = result.split(placeholder).join('NULL');
            } else if (/^-?\d+(\.\d+)?([eE][+-]?\d+)?$/.test(value)) {
                // Numeric literals are inlined without quotes so the engine
                // sees them as numbers, not strings — critical for type matching
                result = result.split(placeholder).join(value);
            } else {
                // Escape single quotes in the value to prevent SQL injection
                const escaped = value.replace(/'/g, "''");
                result = result.split(placeholder).join(`'${escaped}'`);
            }
        }
        return result;
    }

    /**
     * Handles Describe message: returns metadata about a statement or portal.
     * Format: (byte type) (string name\0)  where type is 'S' (statement) or 'P' (portal)
     * @param {Buffer} payload
     */
    handleDescribe(payload) {
        try {
            const descType = String.fromCharCode(payload[0]);
            const name = this.readCString(payload, 1);

            if (descType === 'S') {
                const stmt = this.preparedStatements.get(name.value);
                if (!stmt) {
                    throw new Error(`Prepared statement "${name.value}" does not exist`);
                }

                // Send ParameterDescription with unspecified OIDs (Phase 1)
                const oids = new Array(stmt.paramCount).fill(0);
                this.socket.write(MessageBuilder.parameterDescription(oids));

                // Phase 1: we don't know column types until execution, send NoData
                this.socket.write(MessageBuilder.noData());
            } else if (descType === 'P') {
                const portal = this.portals.get(name.value);
                if (!portal) {
                    throw new Error(`Portal "${name.value}" does not exist`);
                }
                // Phase 1: send NoData since we don't pre-analyze result columns
                this.socket.write(MessageBuilder.noData());
            } else {
                throw new Error(`Invalid Describe target type: ${descType}`);
            }
        } catch (err) {
            console.error('PGWire Describe error:', err.message);
            this.markTransactionFailed();
            this.discardUntilSync = true;
            this.socket.write(MessageBuilder.errorResponse('ERROR', 'XX000', err.message));
        }
    }

    /**
     * Handles Execute message: runs a portal's SQL and sends results.
     * Format: (string portalName\0) (int32 maxRows)
     * @param {Buffer} payload
     */
    handleExecute(payload) {
        try {
            const portalName = this.readCString(payload, 0);
            // maxRows is at portalName.nextOffset (int32), 0 = no limit
            // Phase 1: we ignore maxRows entirely (no portal suspension)

            const portal = this.portals.get(portalName.value);
            if (!portal) {
                throw new Error(`Portal "${portalName.value}" does not exist`);
            }

            const sql = portal.sql;
            console.log(`PGWire Execute: ${sql}`);

            // Pause the message loop so Sync doesn't fire before results are sent
            this.pendingExecute = true;
            this.onQueryHandler(sql, (error, result) => {
                this.pendingExecute = false;
                if (error) {
                    const errCode = error.code || 'XX000';
                    this.discardUntilSync = true;
                    this.socket.write(MessageBuilder.errorResponse('ERROR', errCode, error.message));
                } else {
                    this.sendExecuteResult(result);
                }
                // Resume processing buffered messages (e.g. the pending Sync)
                this.handleData(Buffer.alloc(0));
            });
        } catch (e) {
            this.pendingExecute = false;
            console.error('PGWire Execute error:', e.message);
            this.markTransactionFailed();
            this.discardUntilSync = true;
            this.socket.write(MessageBuilder.errorResponse('ERROR', 'XX000', e.message || 'Internal server error'));
        }
    }

    /**
     * Handles Sync message: ends the extended query sequence.
     * Clears error state and sends ReadyForQuery.
     */
    handleSync() {
        this.discardUntilSync = false;
        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
    }

    /**
     * Handles Close message: removes a prepared statement or portal.
     * Format: (byte type) (string name\0)  where type is 'S' or 'P'
     * @param {Buffer} payload
     */
    handleClose(payload) {
        try {
            const closeType = String.fromCharCode(payload[0]);
            const name = this.readCString(payload, 1);

            if (closeType === 'S') {
                this.preparedStatements.delete(name.value);
            } else if (closeType === 'P') {
                this.portals.delete(name.value);
            } else {
                throw new Error(`Invalid Close target type: ${closeType}`);
            }

            this.socket.write(MessageBuilder.closeComplete());
        } catch (err) {
            console.error('PGWire Close error:', err.message);
            this.markTransactionFailed();
            this.discardUntilSync = true;
            this.socket.write(MessageBuilder.errorResponse('ERROR', 'XX000', err.message));
        }
    }

    /**
     * Builds RowDescription field descriptors from a query result object.
     * @param {{ column_names: string[], column_types?: string[], table_oids?: number[], column_attr_nums?: number[] }} result
     * @returns {Array<{name: string, tableOid: number, columnAttrNum: number, typeOid: number, typeLen: number, typeMod: number}>}
     */
    buildFields(result) {
        const columnTypes = result.column_types || [];
        const tableOids = result.table_oids || [];
        const columnAttrNums = result.column_attr_nums || [];
        return result.column_names.map((name, i) => ({
            name,
            tableOid: tableOids[i] ?? 0,
            columnAttrNum: columnAttrNums[i] ?? 0,
            ...resolveFieldDescriptor(columnTypes[i])
        }));
    }

    /**
     * Sends result for an Execute command (no ReadyForQuery — that comes from Sync).
     * @param {*} result
     */
    sendExecuteResult(result) {
        let tag = 'SELECT 0';
        if (result && Array.isArray(result.rows) && result.column_names) {
            const fields = this.buildFields(result);
            this.socket.write(MessageBuilder.rowDescription(fields));

            for (const row of result.rows) {
                this.socket.write(MessageBuilder.dataRow(row));
            }

            tag = (result.command && !['SELECT_STATEMENT', 'SET_OPERATION'].includes(result.command)) ? result.command : `SELECT ${result.rows.length}`;
        } else if (result && result.status === 'ok') {
            tag = result.command || `SUCCESS`;
        } else if (Array.isArray(result) && result.length === 0) {
            // Empty query result
            this.socket.write(MessageBuilder.emptyQueryResponse());
            return;
        }

        this.socket.write(MessageBuilder.commandComplete(tag));
    }

    /**
     * Sends result for a Simple Query command followed by ReadyForQuery.
     * @param {*} result
     */
    sendResult(result) {
        // Result is expected to be an array of objects for SELECTs,
        // or an object with rowCount for INSERT/UPDATE/DELETE.
        
        let tag = 'SELECT 0';
        if (result && Array.isArray(result.rows) && result.column_names) {
            const fields = this.buildFields(result);
            const fieldsBuf = MessageBuilder.rowDescription(fields);
            this.socket.write(fieldsBuf);

            for (const row of result.rows) {
                // row is already an array of values in the correct order
                this.socket.write(MessageBuilder.dataRow(row));
            }
            
            tag = (result.command && !['SELECT_STATEMENT', 'SET_OPERATION'].includes(result.command)) ? result.command : `SELECT ${result.rows.length}`;
        } else if (result && result.status === 'ok') {
            // Probably INSERT, CREATE TABLE, UPDATE, or DELETE which just returns {"status":"ok"}
            // We can determine the tag based on context or just use a generic 'DO' if not tracked.
            // Ideally, the engine would return the command executed and affected rows.
            tag = result.command || `SUCCESS`; // A generic tag if we don't track the command exactly
        }

        this.socket.write(MessageBuilder.commandComplete(tag));
        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
    }
}
