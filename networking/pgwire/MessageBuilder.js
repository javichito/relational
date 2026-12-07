/**
 * Utility for building PostgreSQL wire protocol response messages.
 * All integers in the protocol are big-endian.
 */

import { writeBinaryValue } from './BinaryResultWriter.js';

const PG_TIMESTAMP_TYPES = new Set([1114, 1184]);

/**
 * Formats a column value into PostgreSQL's text-mode wire representation.
 * PostgreSQL's default `ISO` DateStyle separates the date and time components of
 * TIMESTAMP (OID 1114) and TIMESTAMPTZ (OID 1184) with an ASCII space (`YYYY-MM-DD HH:MM:SS[.ffffff]`),
 * which standard drivers such as pgjdbc `TimestampUtils.parseBackendTimestamp` require.
 * @param {*} val - Non-null column value
 * @param {number|undefined} typeOid - PostgreSQL column type OID
 * @returns {string}
 */
function formatTextWireValue(val, typeOid) {
    const str = String(val);
    if (PG_TIMESTAMP_TYPES.has(typeOid) && str.length >= 19 && str[10] === 'T') {
        return `${str.slice(0, 10)} ${str.slice(11)}`;
    }
    return str;
}

export class MessageBuilder {
    /**
     * Builds an AuthenticationOk message.
     * Format: 'R' (int32 length = 8) (int32 status = 0)
     * @returns {Buffer}
     */
    static authenticationOk() {
        const buffer = Buffer.alloc(9);
        buffer.write('R', 0);
        buffer.writeUInt32BE(8, 1);
        buffer.writeUInt32BE(0, 5);
        return buffer;
    }

    /**
     * Builds an AuthenticationSASL message listing supported SASL mechanism names.
     * Format: 'R' (int32 length) (int32 authType=10) (string mechanism\0)... (\0)
     * @param {string[]} [mechanisms=['SCRAM-SHA-256']] - Supported SASL mechanisms
     * @returns {Buffer}
     */
    static authenticationSASL(mechanisms = ['SCRAM-SHA-256']) {
        const mechBuffers = mechanisms.map((m) => Buffer.from(`${m}\0`, 'utf8'));
        const bodyLen = mechBuffers.reduce((sum, b) => sum + b.length, 0) + 1;
        const length = 4 + 4 + bodyLen;
        const header = Buffer.alloc(9);
        header.write('R', 0);
        header.writeUInt32BE(length, 1);
        header.writeUInt32BE(10, 5);
        return Buffer.concat([header, ...mechBuffers, Buffer.from([0])]);
    }

    /**
     * Builds an AuthenticationSASLContinue message carrying the server-first-message.
     * Format: 'R' (int32 length) (int32 authType=11) (bytes serverFirstMessage)
     * @param {string} serverFirstMessage - UTF-8 SCRAM server-first-message (no null terminator)
     * @returns {Buffer}
     */
    static authenticationSASLContinue(serverFirstMessage) {
        const dataBuf = Buffer.from(serverFirstMessage, 'utf8');
        const length = 4 + 4 + dataBuf.length;
        const header = Buffer.alloc(9);
        header.write('R', 0);
        header.writeUInt32BE(length, 1);
        header.writeUInt32BE(11, 5);
        return Buffer.concat([header, dataBuf]);
    }

    /**
     * Builds an AuthenticationSASLFinal message carrying the server-final-message signature.
     * Format: 'R' (int32 length) (int32 authType=12) (bytes serverFinalMessage)
     * @param {string} serverFinalMessage - UTF-8 SCRAM server-final-message (no null terminator)
     * @returns {Buffer}
     */
    static authenticationSASLFinal(serverFinalMessage) {
        const dataBuf = Buffer.from(serverFinalMessage, 'utf8');
        const length = 4 + 4 + dataBuf.length;
        const header = Buffer.alloc(9);
        header.write('R', 0);
        header.writeUInt32BE(length, 1);
        header.writeUInt32BE(12, 5);
        return Buffer.concat([header, dataBuf]);
    }

    /**
     * Builds a ReadyForQuery message.
     * Format: 'Z' (int32 length = 5) (byte status)
     * @param {string} status - 'I' for idle, 'T' mapped to transaction block, 'E' mapped to failed transaction
     * @returns {Buffer}
     */
    static readyForQuery(status = 'I') {
        const buffer = Buffer.alloc(6);
        buffer.write('Z', 0);
        buffer.writeUInt32BE(5, 1);
        buffer.write(status, 5);
        return buffer;
    }

    /**
     * Builds a CommandComplete message.
     * Format: 'C' (int32 length) (string tag) \0
     * @param {string} tag 
     * @returns {Buffer}
     */
    static commandComplete(tag) {
        const tagLength = Buffer.byteLength(tag);
        const length = 4 + tagLength + 1;
        const buffer = Buffer.alloc(1 + length);
        buffer.write('C', 0);
        buffer.writeUInt32BE(length, 1);
        buffer.write(tag, 5);
        buffer.writeUInt8(0, 5 + tagLength);
        return buffer;
    }

    /**
     * Builds a RowDescription message.
     * Format: 'T' (int32 length) (int16 numFields) then for each field: (string name \0) (int32 tableOid) (int16 columnAttrNum) (int32 typeOid) (int16 typeSize) (int32 typeModifier) (int16 formatCode)
     * @param {Array<{name: string, tableOid?: number, columnAttrNum?: number, typeOid?: number, typeLen?: number, typeMod?: number, formatCode?: number}>} fields
     * @returns {Buffer}
     */
    static rowDescription(fields) {
        let length = 4 + 2; // length field + numFields field
        const fieldBuffers = fields.map(field => {
            const nameBuf = Buffer.from(field.name + '\0', 'utf8');
            const infoBuf = Buffer.alloc(18);
            infoBuf.writeUInt32BE(field.tableOid ?? 0, 0);
            infoBuf.writeInt16BE(field.columnAttrNum ?? 0, 4);
            infoBuf.writeUInt32BE(field.typeOid ?? 25, 6);
            infoBuf.writeInt16BE(field.typeLen ?? -1, 10);
            infoBuf.writeInt32BE(field.typeMod ?? -1, 12);
            infoBuf.writeInt16BE(field.formatCode ?? 0, 16);

            length += nameBuf.length + infoBuf.length;
            return Buffer.concat([nameBuf, infoBuf]);
        });

        const headerBuf = Buffer.alloc(7);
        headerBuf.write('T', 0);
        headerBuf.writeUInt32BE(length, 1);
        headerBuf.writeInt16BE(fields.length, 5);

        return Buffer.concat([headerBuf, ...fieldBuffers]);
    }

    /**
     * Builds a DataRow message supporting both text (format 0) and binary (format 1) columns.
     * Format: 'D' (int32 length) (int16 numColumns) then for each column: (int32 colLength) (bytes data)
     * @param {Array<any>} values
     * @param {Array<{ typeOid?: number, formatCode?: number }>|null} [fields=null]
     * @returns {Buffer}
     */
    static dataRow(values, fields = null) {
        let length = 4 + 2; // length field + numColumns field
        const valBuffers = values.map((val, i) => {
            if (val === null || val === undefined) {
                const nullBuf = Buffer.alloc(4);
                nullBuf.writeInt32BE(-1, 0); // -1 length means NULL
                length += 4;
                return nullBuf;
            }
            const field = fields?.[i];
            const formatCode = field?.formatCode ?? 0;
            const dataBuf = formatCode === 1
                ? writeBinaryValue(val, field?.typeOid ?? 25)
                : Buffer.from(formatTextWireValue(val, field?.typeOid), 'utf8');
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeUInt32BE(dataBuf.length, 0);
            length += 4 + dataBuf.length;
            return Buffer.concat([lenBuf, dataBuf]);
        });

        const headerBuf = Buffer.alloc(7);
        headerBuf.write('D', 0);
        headerBuf.writeUInt32BE(length, 1);
        headerBuf.writeInt16BE(values.length, 5);

        return Buffer.concat([headerBuf, ...valBuffers]);
    }

    /**
     * Builds an ErrorResponse message with mandatory severity (`S`), non-localized severity (`V`),
     * SQLSTATE (`C`), primary message (`M`), and optional structured diagnostic fields.
     * Format: 'E' (int32 length) (byte fieldType) (string value) \0 ... \0
     * @param {string} severity
     * @param {string} code
     * @param {string} message
     * @param {{ detail?: string, hint?: string, position?: number|string, schemaName?: string, tableName?: string, columnName?: string, constraintName?: string }|null} [details=null]
     * @returns {Buffer}
     */
    static errorResponse(severity, code, message, details = null) {
        const parts = [
            Buffer.from('S' + severity + '\0', 'utf8'),
            Buffer.from('V' + severity + '\0', 'utf8'),
            Buffer.from('C' + code + '\0', 'utf8'),
            Buffer.from('M' + message + '\0', 'utf8')
        ];
        if (details && typeof details === 'object') {
            if (details.detail !== undefined && details.detail !== null && details.detail !== '') {
                parts.push(Buffer.from('D' + String(details.detail) + '\0', 'utf8'));
            }
            if (details.hint !== undefined && details.hint !== null && details.hint !== '') {
                parts.push(Buffer.from('H' + String(details.hint) + '\0', 'utf8'));
            }
            if (details.position !== undefined && details.position !== null && details.position !== '') {
                parts.push(Buffer.from('P' + String(details.position) + '\0', 'utf8'));
            }
            if (details.schemaName !== undefined && details.schemaName !== null && details.schemaName !== '') {
                parts.push(Buffer.from('s' + String(details.schemaName) + '\0', 'utf8'));
            }
            if (details.tableName !== undefined && details.tableName !== null && details.tableName !== '') {
                parts.push(Buffer.from('t' + String(details.tableName) + '\0', 'utf8'));
            }
            if (details.columnName !== undefined && details.columnName !== null && details.columnName !== '') {
                parts.push(Buffer.from('c' + String(details.columnName) + '\0', 'utf8'));
            }
            if (details.constraintName !== undefined && details.constraintName !== null && details.constraintName !== '') {
                parts.push(Buffer.from('n' + String(details.constraintName) + '\0', 'utf8'));
            }
        }
        parts.push(Buffer.from('\0')); // Terminator
        const payload = Buffer.concat(parts);
        const length = 4 + payload.length;

        const headerBuf = Buffer.alloc(5);
        headerBuf.write('E', 0);
        headerBuf.writeUInt32BE(length, 1);

        return Buffer.concat([headerBuf, payload]);
    }

    /**
     * Builds a NoticeResponse message.
     * @param {string} severity 
     * @param {string} code 
     * @param {string} message 
     * @returns {Buffer}
     */
    static noticeResponse(severity, code, message) {
        const errorBuf = this.errorResponse(severity, code, message);
        errorBuf.write('N', 0); // Override 'E' with 'N'
        return errorBuf;
    }

    /**
     * Builds a ParseComplete message (Extended Query protocol).
     * Format: '1' (int32 length = 4)
     * @returns {Buffer}
     */
    static parseComplete() {
        const buffer = Buffer.alloc(5);
        buffer.write('1', 0);
        buffer.writeUInt32BE(4, 1);
        return buffer;
    }

    /**
     * Builds a BindComplete message (Extended Query protocol).
     * Format: '2' (int32 length = 4)
     * @returns {Buffer}
     */
    static bindComplete() {
        const buffer = Buffer.alloc(5);
        buffer.write('2', 0);
        buffer.writeUInt32BE(4, 1);
        return buffer;
    }

    /**
     * Builds a CloseComplete message (Extended Query protocol).
     * Format: '3' (int32 length = 4)
     * @returns {Buffer}
     */
    static closeComplete() {
        const buffer = Buffer.alloc(5);
        buffer.write('3', 0);
        buffer.writeUInt32BE(4, 1);
        return buffer;
    }

    /**
     * Builds a NoData message indicating the statement produces no rows.
     * Format: 'n' (int32 length = 4)
     * @returns {Buffer}
     */
    static noData() {
        const buffer = Buffer.alloc(5);
        buffer.write('n', 0);
        buffer.writeUInt32BE(4, 1);
        return buffer;
    }

    /**
     * Builds a ParameterDescription message listing parameter type OIDs.
     * Format: 't' (int32 length) (int16 paramCount) (int32 oid)...
     * @param {number[]} oids - Array of parameter type OIDs
     * @returns {Buffer}
     */
    static parameterDescription(oids) {
        const paramCount = oids.length;
        const length = 4 + 2 + (paramCount * 4);
        const buffer = Buffer.alloc(1 + length);
        buffer.write('t', 0);
        buffer.writeUInt32BE(length, 1);
        buffer.writeInt16BE(paramCount, 5);
        for (let i = 0; i < paramCount; i++) {
            buffer.writeUInt32BE(oids[i], 7 + (i * 4));
        }
        return buffer;
    }

    /**
     * Builds an EmptyQueryResponse message for empty query strings.
     * Format: 'I' (int32 length = 4)
     * @returns {Buffer}
     */
    static emptyQueryResponse() {
        const buffer = Buffer.alloc(5);
        buffer.write('I', 0);
        buffer.writeUInt32BE(4, 1);
        return buffer;
    }

    /**
     * Builds a PortalSuspended message when Execute reaches a non-zero maxRows limit
     * with additional rows still pending on the portal.
     * Format: 's' (int32 length = 4)
     * @returns {Buffer}
     */
    static portalSuspended() {
        const buffer = Buffer.alloc(5);
        buffer.write('s', 0);
        buffer.writeUInt32BE(4, 1);
        return buffer;
    }

    /**
     * Builds a ParameterStatus message sent during startup to inform clients
     * about server configuration (encoding, date format, version, etc.).
     * Format: 'S' (int32 length) (string name \0) (string value \0)
     * @param {string} name - Parameter name
     * @param {string} value - Parameter value
     * @returns {Buffer}
     */
    static parameterStatus(name, value) {
        const nameBuf = Buffer.from(name + '\0', 'utf8');
        const valueBuf = Buffer.from(value + '\0', 'utf8');
        const length = 4 + nameBuf.length + valueBuf.length;
        const headerBuf = Buffer.alloc(5);
        headerBuf.write('S', 0);
        headerBuf.writeUInt32BE(length, 1);
        return Buffer.concat([headerBuf, nameBuf, valueBuf]);
    }

    /**
     * Builds a BackendKeyData message with identifiers needed for cancel requests.
     * Format: 'K' (int32 length = 12) (int32 processId) (int32 secretKey)
     * @param {number} processId - Server process ID
     * @param {number} secretKey - Secret key for cancel requests
     * @returns {Buffer}
     */
    static backendKeyData(processId, secretKey) {
        const buffer = Buffer.alloc(13);
        buffer.write('K', 0);
        buffer.writeUInt32BE(12, 1);
        buffer.writeInt32BE(processId, 5);
        buffer.writeInt32BE(secretKey, 9);
        return buffer;
    }

    /**
     * Builds a CopyInResponse or CopyOutResponse frame header (`'G'` or `'H'`).
     * Format: type (1) + int32 len + int8 overallFormat + int16 colCount + colCount * int16 format
     * @param {string} msgType - `'G'` (CopyInResponse) or `'H'` (CopyOutResponse)
     * @param {number} columnCount - Number of columns being transferred
     * @param {number} [overallFormat=0] - Overall format (`0` text, `1` binary)
     * @param {number[]|null} [columnFormats=null] - Per-column format codes
     * @returns {Buffer}
     */
    static _copyResponse(msgType, columnCount, overallFormat = 0, columnFormats = null) {
        const len = 4 + 1 + 2 + (columnCount * 2);
        const buf = Buffer.alloc(1 + len);
        buf.write(msgType, 0);
        buf.writeUInt32BE(len, 1);
        buf.writeUInt8(overallFormat, 5);
        buf.writeUInt16BE(columnCount, 6);
        for (let i = 0; i < columnCount; i++) {
            buf.writeUInt16BE(columnFormats?.[i] ?? overallFormat, 8 + (i * 2));
        }
        return buf;
    }

    /**
     * Builds a CopyInResponse message (`'G'`) initiating client-to-server streaming.
     * @param {number} columnCount - Number of target columns
     * @param {number} [overallFormat=0] - Overall format (`0` text/csv)
     * @param {number[]|null} [columnFormats=null] - Optional per-column format codes
     * @returns {Buffer}
     */
    static copyInResponse(columnCount, overallFormat = 0, columnFormats = null) {
        return this._copyResponse('G', columnCount, overallFormat, columnFormats);
    }

    /**
     * Builds a CopyOutResponse message (`'H'`) initiating server-to-client streaming.
     * @param {number} columnCount - Number of exported columns
     * @param {number} [overallFormat=0] - Overall format (`0` text/csv)
     * @param {number[]|null} [columnFormats=null] - Optional per-column format codes
     * @returns {Buffer}
     */
    static copyOutResponse(columnCount, overallFormat = 0, columnFormats = null) {
        return this._copyResponse('H', columnCount, overallFormat, columnFormats);
    }

    /**
     * Builds a CopyBothResponse message (`'W'`) initiating bidirectional replication streaming.
     * @param {number} [columnCount=0] - Number of columns
     * @param {number} [overallFormat=0] - Overall format code (`0` = text, `1` = binary)
     * @param {number[]|null} [columnFormats=null] - Optional per-column format codes
     * @returns {Buffer}
     */
    static copyBothResponse(columnCount = 0, overallFormat = 0, columnFormats = null) {
        return this._copyResponse('W', columnCount, overallFormat, columnFormats);
    }

    /**
     * Builds a CopyData message (`'d'`) wrapping a chunk of COPY text/CSV bytes.
     * @param {Buffer|string} data - Payload bytes
     * @returns {Buffer}
     */
    static copyData(data) {
        const dataBuf = Buffer.isBuffer(data) ? data : Buffer.from(data, 'utf8');
        const len = 4 + dataBuf.length;
        const header = Buffer.alloc(5);
        header.write('d', 0);
        header.writeUInt32BE(len, 1);
        return Buffer.concat([header, dataBuf]);
    }

    /**
     * Builds a CopyDone message (`'c'`) terminating a COPY stream.
     * @returns {Buffer}
     */
    static copyDone() {
        const buf = Buffer.alloc(5);
        buf.write('c', 0);
        buf.writeUInt32BE(4, 1);
        return buf;
    }

    /**
     * Builds a NotificationResponse message (`'A'`) delivering an asynchronous `NOTIFY` event.
     * Format: `'A'` + Int32 len + Int32 backendPid + CString channel + CString payload.
     * @param {number} backendPid - Backend process/connection identifier of sender
     * @param {string} channel - Notification channel name
     * @param {string} [payload=''] - Optional notification payload text
     * @returns {Buffer}
     */
    static notificationResponse(backendPid, channel, payload = '') {
        const chBuf = Buffer.from(String(channel ?? ''), 'utf8');
        const plBuf = Buffer.from(String(payload ?? ''), 'utf8');
        const len = 4 + 4 + chBuf.length + 1 + plBuf.length + 1;
        const buf = Buffer.alloc(1 + len);
        buf.write('A', 0);
        buf.writeUInt32BE(len, 1);
        buf.writeInt32BE(backendPid | 0, 5);
        chBuf.copy(buf, 9);
        buf[9 + chBuf.length] = 0;
        const payloadOffset = 9 + chBuf.length + 1;
        plBuf.copy(buf, payloadOffset);
        buf[payloadOffset + plBuf.length] = 0;
        return buf;
    }
}
