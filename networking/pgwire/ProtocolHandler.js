import { MessageBuilder } from './MessageBuilder.js';

const STATE_STARTUP = 0;
const STATE_AWAITING_AUTH = 1;
const STATE_AUTHENTICATED = 2;
const STATE_READY = 3;

export class ProtocolHandler {
    /**
     * @param {import('net').Socket} socket 
     * @param {(query: string, proxyCallback: (err, result) => void) => void} onQueryHandler 
     * @param {{ transaction: object|null }} session - Shared session state for this connection
     * @param {import('./Authenticator.js').Authenticator|null} authenticator - Null for trust mode
     */
    constructor(socket, onQueryHandler, session, authenticator = null) {
        this.socket = socket;
        this.onQueryHandler = onQueryHandler;
        this.session = session;
        this.authenticator = authenticator;
        this.state = STATE_STARTUP;
        this.buffer = Buffer.alloc(0);
        this.startupParams = {};
        this.authSalt = null;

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
        return 'T';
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
                        this.state = STATE_AUTHENTICATED;
                        this.socket.write(MessageBuilder.authenticationOk());
                        this.state = STATE_READY;
                        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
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
                        this.state = STATE_AUTHENTICATED;
                        this.socket.write(MessageBuilder.authenticationOk());
                        this.state = STATE_READY;
                        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                    } else {
                        console.error('PGWire: MD5 authentication failed.');
                        this.socket.write(MessageBuilder.errorResponse('FATAL', '28P01', 'password authentication failed for user "' + username + '"'));
                        this.socket.end();
                        return;
                    }
                } else {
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

    handleMessage(type, payload) {
        switch (type) {
            case 'Q': {
                // Simple Query: the payload must be a null-terminated string
                if (payload.length === 0 || payload[payload.length - 1] !== 0) {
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
                    this.socket.write(MessageBuilder.errorResponse('ERROR', 'XX000', e.message || 'Internal server error'));
                    this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                }
                break;
            }
            case 'X': {
                // Terminate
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

    sendResult(result) {
        // Result is expected to be an array of objects for SELECTs,
        // or an object with rowCount for INSERT/UPDATE/DELETE.
        
        let tag = 'SELECT 0';
        if (result && Array.isArray(result.rows) && result.column_names) {
            // It's a configured result object containing column_names and rows (arrays of values)
            const fields = result.column_names.map(name => ({ name, typeOid: 25 /* TEXT by default */ }));
            const fieldsBuf = MessageBuilder.rowDescription(fields);
            this.socket.write(fieldsBuf);

            for (const row of result.rows) {
                // row is already an array of values in the correct order
                this.socket.write(MessageBuilder.dataRow(row));
            }
            
            tag = `SELECT ${result.rows.length}`;
        } else if (result && result.status === 'ok') {
            // Probably INSERT, CREATE TABLE, UPDATE, or DELETE which just returns {"status":"ok"}
            // We can determine the tag based on context or just use a generic 'DO' if not tracked.
            // Ideally, the engine would return the command executed and affected rows.
            tag = `SUCCESS`; // A generic tag if we don't track the command exactly
        }

        this.socket.write(MessageBuilder.commandComplete(tag));
        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
    }
}
