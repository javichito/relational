import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { encode, decode } from '../storage/lsm/BinaryCodec.js';
import {
    UuidValue,
    ByteaValue,
    JsonValue,
    JsonbValue,
    ArrayValue,
    parseUuid
} from '../execution-engine/ValueUtils.js';

/**
 * Build a PostgreSQL v3 frontend wire frame.
 * @param {string} typeChar - Single ASCII message tag character
 * @param {Buffer} payloadBuf - Frame payload bytes
 * @returns {Buffer}
 */
function buildFrontendMessage(typeChar, payloadBuf) {
    const frame = Buffer.alloc(5 + payloadBuf.length);
    frame.write(typeChar, 0, 1, 'ascii');
    frame.writeInt32BE(4 + payloadBuf.length, 1);
    payloadBuf.copy(frame, 5);
    return frame;
}

/**
 * Build a PostgreSQL v3 StartupMessage frame.
 * @param {Object<string, string>} params - Startup key/value parameters
 * @returns {Buffer}
 */
function buildStartupMessage(params = { user: 'postgres', database: 'relational' }) {
    const parts = [];
    for (const [k, v] of Object.entries(params)) {
        parts.push(Buffer.from(`${k}\0${v}\0`, 'utf8'));
    }
    parts.push(Buffer.from([0]));
    const body = Buffer.concat(parts);
    const header = Buffer.alloc(8);
    header.writeInt32BE(8 + body.length, 0);
    header.writeInt32BE(196608, 4);
    return Buffer.concat([header, body]);
}

/**
 * Build a PgWire Parse ('P') frame.
 * @param {string} stmtName - Prepared statement name
 * @param {string} sql - SQL statement
 * @param {number[]} [paramOids=[]] - Parameter type OIDs
 * @returns {Buffer}
 */
function buildParse(stmtName, sql, paramOids = []) {
    const head = Buffer.from(`${stmtName}\0${sql}\0`, 'utf8');
    const oidsBuf = Buffer.alloc(2 + paramOids.length * 4);
    oidsBuf.writeInt16BE(paramOids.length, 0);
    paramOids.forEach((oid, i) => oidsBuf.writeUInt32BE(oid, 2 + i * 4));
    return buildFrontendMessage('P', Buffer.concat([head, oidsBuf]));
}

/**
 * Build a PgWire Bind ('B') frame supporting per-parameter and per-result format codes (0=text, 1=binary).
 * @param {string} portalName - Portal name
 * @param {string} stmtName - Prepared statement name
 * @param {Array<Buffer|string|null>} params - Raw parameter payloads
 * @param {number[]} [paramFormatCodes=[]] - Parameter format codes
 * @param {number[]} [resultFormatCodes=[]] - Result format codes
 * @returns {Buffer}
 */
function buildBind(portalName, stmtName, params = [], paramFormatCodes = [], resultFormatCodes = []) {
    const head = Buffer.from(`${portalName}\0${stmtName}\0`, 'utf8');

    const pfBuf = Buffer.alloc(2 + paramFormatCodes.length * 2);
    pfBuf.writeInt16BE(paramFormatCodes.length, 0);
    paramFormatCodes.forEach((fc, i) => pfBuf.writeInt16BE(fc, 2 + i * 2));

    const pCountBuf = Buffer.alloc(2);
    pCountBuf.writeInt16BE(params.length, 0);
    const paramBufs = params.map((val) => {
        if (val === null || val === undefined) {
            const len = Buffer.alloc(4);
            len.writeInt32BE(-1, 0);
            return len;
        }
        const bytes = Buffer.isBuffer(val) ? val : Buffer.from(String(val), 'utf8');
        const len = Buffer.alloc(4);
        len.writeInt32BE(bytes.length, 0);
        return Buffer.concat([len, bytes]);
    });

    const rfBuf = Buffer.alloc(2 + resultFormatCodes.length * 2);
    rfBuf.writeInt16BE(resultFormatCodes.length, 0);
    resultFormatCodes.forEach((fc, i) => rfBuf.writeInt16BE(fc, 2 + i * 2));

    return buildFrontendMessage('B', Buffer.concat([head, pfBuf, pCountBuf, ...paramBufs, rfBuf]));
}

/**
 * Build a PgWire Describe ('D') frame.
 * @param {'S'|'P'} kind - Statement or Portal
 * @param {string} name - Object name
 * @returns {Buffer}
 */
function buildDescribe(kind, name) {
    return buildFrontendMessage('D', Buffer.from(`${kind}${name}\0`, 'utf8'));
}

/**
 * Build a PgWire Execute ('E') frame.
 * @param {string} portalName - Portal name
 * @param {number} [maxRows=0] - Row cap (0 = unlimited)
 * @returns {Buffer}
 */
function buildExecute(portalName, maxRows = 0) {
    const nameBuf = Buffer.from(`${portalName}\0`, 'utf8');
    const maxBuf = Buffer.alloc(4);
    maxBuf.writeInt32BE(maxRows, 0);
    return buildFrontendMessage('E', Buffer.concat([nameBuf, maxBuf]));
}

/**
 * Parse framed PostgreSQL v3 backend messages from a accumulated receive buffer.
 * @param {Buffer} buf - Raw backend bytes
 * @returns {Array<{ type: string, payload: Buffer, fields?: Array<Object>, columns?: Array<Buffer|null>, tag?: string, errorMessage?: string }>}
 */
function parseBackendMessages(buf) {
    const msgs = [];
    let offset = 0;
    while (offset + 5 <= buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readInt32BE(offset + 1);
        if (offset + 1 + length > buf.length) break;
        const payload = buf.subarray(offset + 5, offset + 1 + length);
        offset += 1 + length;

        const msg = { type, payload };
        if (type === 'T') {
            const numCols = payload.readInt16BE(0);
            let p = 2;
            const fields = [];
            for (let c = 0; c < numCols; c++) {
                const nul = payload.indexOf(0, p);
                const name = payload.toString('utf8', p, nul);
                p = nul + 1;
                const tableOid = payload.readUInt32BE(p);
                const columnAttrNum = payload.readInt16BE(p + 4);
                const typeOid = payload.readUInt32BE(p + 6);
                const typeLen = payload.readInt16BE(p + 10);
                const typeMod = payload.readInt32BE(p + 12);
                const formatCode = payload.readInt16BE(p + 16);
                p += 18;
                fields.push({ name, tableOid, columnAttrNum, typeOid, typeLen, typeMod, formatCode });
            }
            msg.fields = fields;
        } else if (type === 'D') {
            const numCols = payload.readInt16BE(0);
            let p = 2;
            const columns = [];
            for (let c = 0; c < numCols; c++) {
                const colLen = payload.readInt32BE(p);
                p += 4;
                if (colLen === -1) {
                    columns.push(null);
                } else {
                    columns.push(Buffer.from(payload.subarray(p, p + colLen)));
                    p += colLen;
                }
            }
            msg.columns = columns;
        } else if (type === 'C') {
            msg.tag = payload.toString('utf8', 0, payload.length - 1);
        } else if (type === 'E') {
            msg.errorMessage = payload.toString('utf8');
        }
        msgs.push(msg);
    }
    return msgs;
}

/**
 * Send raw frontend frames over a PgWire socket and resolve once ReadyForQuery ('Z') arrives.
 * @param {net.Socket} sock - Connected socket
 * @param {Buffer} data - Wire payload
 * @returns {Promise<Array<Object>>} Parsed backend messages
 */
function sendAndAwaitReady(sock, data) {
    return new Promise((resolve, reject) => {
        const chunks = [];
        const onData = (chunk) => {
            chunks.push(chunk);
            const full = Buffer.concat(chunks);
            const msgs = parseBackendMessages(full);
            if (msgs.some(m => m.type === 'Z')) {
                cleanup();
                resolve(msgs);
            }
        };
        const onErr = (err) => {
            cleanup();
            reject(err);
        };
        const cleanup = () => {
            sock.off('data', onData);
            sock.off('error', onErr);
        };
        sock.on('data', onData);
        sock.on('error', onErr);
        sock.write(data);
    });
}

/**
 * Build a PostgreSQL 1-D binary array payload containing INT4 or TEXT elements (with NULL support).
 * @param {number} elemOid - Element OID (23 = INT4, 25 = TEXT)
 * @param {Array<number|string|null>} elems - Elements
 * @returns {Buffer}
 */
function buildPgBinaryArray(elemOid, elems) {
    const hasNull = elems.some(e => e === null) ? 1 : 0;
    const hdr = Buffer.alloc(20);
    hdr.writeInt32BE(1, 0);
    hdr.writeInt32BE(hasNull, 4);
    hdr.writeInt32BE(elemOid, 8);
    hdr.writeInt32BE(elems.length, 12);
    hdr.writeInt32BE(1, 16);
    const parts = [hdr];
    for (const el of elems) {
        if (el === null) {
            const len = Buffer.alloc(4);
            len.writeInt32BE(-1, 0);
            parts.push(len);
        } else {
            let payload;
            if (elemOid === 23) {
                payload = Buffer.alloc(4);
                payload.writeInt32BE(el, 0);
            } else {
                payload = Buffer.from(String(el), 'utf8');
            }
            const len = Buffer.alloc(4);
            len.writeInt32BE(payload.length, 0);
            parts.push(len, payload);
        }
    }
    return Buffer.concat(parts);
}

describe('Core PostgreSQL Types (UUID, JSON/JSONB, BYTEA, ARRAY): BinaryCodec & PgWire', () => {
    test('BinaryCodec round-trips UuidValue, ByteaValue, JsonValue, JsonbValue, and ArrayValue faithfully', () => {
        const u = parseUuid('550E8400-E29B-41D4-A716-446655440000');
        const decU = decode(encode(u));
        expect(decU).toBeInstanceOf(UuidValue);
        expect(decU.toString()).toBe('550e8400-e29b-41d4-a716-446655440000');

        const b = new ByteaValue(Buffer.from([0x00, 0xfe, 0xed, 0xfa, 0xce]));
        const decB = decode(encode(b));
        expect(decB).toBeInstanceOf(ByteaValue);
        expect(decB.buffer.equals(b.buffer)).toBe(true);

        const j = new JsonValue('{ "z": 1, "a": true }');
        const decJ = decode(encode(j));
        expect(decJ).toBeInstanceOf(JsonValue);
        expect(decJ.value).toBe('{ "z": 1, "a": true }');

        const jb = new JsonbValue({ b: [1, 2], a: 'hello' });
        const decJb = decode(encode(jb));
        expect(decJb).toBeInstanceOf(JsonbValue);
        expect(decJb.value).toBe('{"a":"hello","b":[1,2]}');

        const jbScalarStr = new JsonbValue('k2');
        const decJbStr = decode(encode(jbScalarStr));
        expect(decJbStr).toBeInstanceOf(JsonbValue);
        expect(decJbStr.parsed).toBe('k2');
        expect(decJbStr.value).toBe('"k2"');

        const arrInt = new ArrayValue([10, null, -5, 42], 'INTEGER');
        const decArr = decode(encode(arrInt));
        expect(decArr).toBeInstanceOf(ArrayValue);
        expect(decArr.elementType).toBe('INTEGER');
        expect(decArr.elements).toEqual([10, null, -5, 42]);

        const arrEmpty = new ArrayValue([], 'TEXT');
        const decEmpty = decode(encode(arrEmpty));
        expect(decEmpty).toBeInstanceOf(ArrayValue);
        expect(decEmpty.elementType).toBe('TEXT');
        expect(decEmpty.elements).toEqual([]);
    });

    describe('PgWire Text & Binary Protocol Round-Trips and Type OIDs', () => {
        let tempDir;
        let server;
        let port;
        let shutdownEngine;

        beforeAll(async () => {
            tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-pgtypes-wire-'));
            process.env.DATA_DIR = tempDir;
            const execMod = await import('../execution-engine/index.js');
            shutdownEngine = execMod.shutdown;
            const { PgWireServer } = await import('../networking/pgwire/PgWireServer.js');
            server = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' });
            server.start();
            await new Promise((resolve) => server.server.once('listening', resolve));
            port = server.server.address().port;
        });

        afterAll(async () => {
            if (server) {
                await server.drainAndClose(500);
            }
            if (shutdownEngine) {
                await shutdownEngine();
            }
            if (tempDir) {
                await fs.rm(tempDir, { recursive: true, force: true });
            }
        });

        test('transfers UUID, BYTEA, JSON, JSONB, INTEGER[], and TEXT[] over PgWire binary & text formats with exact OIDs', async () => {
            const sock = await new Promise((resolve, reject) => {
                const s = net.connect(port, '127.0.0.1', () => resolve(s));
                s.on('error', reject);
            });

            try {
                // Handshake
                const handshakePromise = new Promise((resolve) => {
                    const chunks = [];
                    const onData = (chunk) => {
                        chunks.push(chunk);
                        const full = Buffer.concat(chunks);
                        const msgs = parseBackendMessages(full);
                        if (msgs.some(m => m.type === 'Z')) {
                            sock.off('data', onData);
                            resolve(msgs);
                        }
                    };
                    sock.on('data', onData);
                });
                sock.write(buildStartupMessage());
                await handshakePromise;

                const sendSimple = (sql) => {
                    const p = Buffer.from(`${sql}\0`, 'utf8');
                    return sendAndAwaitReady(sock, buildFrontendMessage('Q', p));
                };

                const createMsgs = await sendSimple(
                    'CREATE TABLE wire_core_types (id UUID PRIMARY KEY, payload BYTEA, meta JSON, doc JSONB, nums INTEGER[], tags TEXT[]);'
                );
                expect(createMsgs.find(m => m.type === 'E')).toBeUndefined();

                // Insert via PgWire Extended Query using binary format (1) for EVERY column parameter
                const sampleUuidStr = '11223344-5566-7788-99aa-bbccddeeff00';
                const uuidBin = Buffer.from(sampleUuidStr.replace(/-/g, ''), 'hex');
                const byteaBin = Buffer.from([0xde, 0xad, 0xbe, 0xef, 0x00, 0x01]);
                const jsonBin = Buffer.from('{ "k": 1 }', 'utf8');
                const jsonbBin = Buffer.concat([Buffer.from([0x01]), Buffer.from('{"z":9,"a":"ok"}', 'utf8')]);
                const numsArrBin = buildPgBinaryArray(23, [7, null, 42]);
                const tagsArrBin = buildPgBinaryArray(25, ['alpha', null, 'a,b']);

                const insertPipeline = Buffer.concat([
                    buildParse(
                        'ins_core',
                        'INSERT INTO wire_core_types VALUES ($1, $2, $3, $4, $5, $6);',
                        [2950, 17, 114, 3802, 1007, 1009]
                    ),
                    buildBind(
                        'p_ins',
                        'ins_core',
                        [uuidBin, byteaBin, jsonBin, jsonbBin, numsArrBin, tagsArrBin],
                        [1],
                        [0]
                    ),
                    buildExecute('p_ins', 0),
                    buildFrontendMessage('S', Buffer.alloc(0))
                ]);
                const insMsgs = await sendAndAwaitReady(sock, insertPipeline);
                expect(insMsgs.find(m => m.type === 'E')).toBeUndefined();
                expect(insMsgs.find(m => m.type === 'C')?.tag).toBe('INSERT 0 1');

                // Select in BINARY result format (resultFormatCodes = [1]) and inspect RowDescription OIDs & binary DataRow
                const selectBinPipeline = Buffer.concat([
                    buildParse('sel_core', 'SELECT id, payload, meta, doc, nums, tags FROM wire_core_types;', []),
                    buildBind('p_bin', 'sel_core', [], [], [1]),
                    buildDescribe('P', 'p_bin'),
                    buildExecute('p_bin', 0),
                    buildFrontendMessage('S', Buffer.alloc(0))
                ]);
                const binMsgs = await sendAndAwaitReady(sock, selectBinPipeline);
                expect(binMsgs.find(m => m.type === 'E')).toBeUndefined();

                const rowDesc = binMsgs.find(m => m.type === 'T');
                expect(rowDesc.fields.map(f => f.typeOid)).toEqual([2950, 17, 114, 3802, 1007, 1009]);
                expect(rowDesc.fields.map(f => f.formatCode)).toEqual([1, 1, 1, 1, 1, 1]);

                const dataRow = binMsgs.find(m => m.type === 'D');
                expect(dataRow).toBeDefined();
                const [cUuid, cBytea, cJson, cJsonb, cNums, cTags] = dataRow.columns;

                expect(cUuid.equals(uuidBin)).toBe(true);
                expect(cBytea.equals(byteaBin)).toBe(true);
                expect(cJson.toString('utf8')).toBe('{ "k": 1 }');
                expect(cJsonb[0]).toBe(1);
                expect(cJsonb.subarray(1).toString('utf8')).toBe('{"a":"ok","z":9}');

                // Verify binary INT4[] payload
                expect(cNums.readInt32BE(0)).toBe(1);    // ndim
                expect(cNums.readInt32BE(4)).toBe(1);    // hasNull
                expect(cNums.readInt32BE(8)).toBe(23);   // elemOid INT4
                expect(cNums.readInt32BE(12)).toBe(3);   // count
                expect(cNums.readInt32BE(20)).toBe(4);   // elem 0 len
                expect(cNums.readInt32BE(24)).toBe(7);   // elem 0 value
                expect(cNums.readInt32BE(28)).toBe(-1);  // elem 1 NULL
                expect(cNums.readInt32BE(32)).toBe(4);   // elem 2 len
                expect(cNums.readInt32BE(36)).toBe(42);  // elem 2 value

                // Verify binary TEXT[] payload
                expect(cTags.readInt32BE(0)).toBe(1);
                expect(cTags.readInt32BE(8)).toBe(25);
                expect(cTags.readInt32BE(12)).toBe(3);

                // Select in TEXT result format
                const textMsgs = await sendSimple('SELECT id, payload, doc, nums, tags FROM wire_core_types;');
                const textRow = textMsgs.find(m => m.type === 'D').columns.map(b => b.toString('utf8'));
                expect(textRow).toEqual([
                    '11223344-5566-7788-99aa-bbccddeeff00',
                    '\\xdeadbeef0001',
                    '{"a":"ok","z":9}',
                    '{7,NULL,42}',
                    '{alpha,NULL,"a,b"}'
                ]);
            } finally {
                if (!sock.destroyed) {
                    sock.end(buildFrontendMessage('X', Buffer.alloc(0)));
                }
            }
        });
    });
});
