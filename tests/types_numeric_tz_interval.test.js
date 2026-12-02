import { jest } from '@jest/globals';
import fs from 'fs';
import os from 'os';
import path from 'path';
import { EventEmitter } from 'events';
import { Catalog } from '../catalog/Catalog.js';
import { ColumnDescriptor, computeAttTypmod, formatColumnTypeDisplay } from '../catalog/ColumnDescriptor.js';
import { ProtocolHandler } from '../networking/pgwire/ProtocolHandler.js';
import { QueryProxy } from '../networking/pgwire/QueryProxy.js';
import { readBinaryParam } from '../networking/pgwire/BinaryParamReader.js';
import { writeBinaryValue } from '../networking/pgwire/BinaryResultWriter.js';
import { ArrayValue, Decimal, IntervalValue } from '../execution-engine/ValueUtils.js';
import { shutdown } from '../execution-engine/index.js';

/**
 * In-memory mock TCP socket for driving ProtocolHandler without binding real ports.
 */
class MockSocket extends EventEmitter {
    constructor() {
        super();
        this.chunks = [];
        this.ended = false;
    }

    write(buf) {
        this.chunks.push(Buffer.from(buf));
        this.emit('written');
        return true;
    }

    end() {
        this.ended = true;
    }

    drain() {
        const all = Buffer.concat(this.chunks);
        this.chunks = [];
        return all;
    }
}

/**
 * Parses PostgreSQL v3 backend wire messages from a Buffer.
 * @param {Buffer} buf
 * @returns {Array<Object>}
 */
function parseBackendMessages(buf) {
    const msgs = [];
    let offset = 0;

    while (offset < buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readUInt32BE(offset + 1);
        const payload = buf.subarray(offset + 5, offset + 1 + length);
        offset += 1 + length;

        const msg = { type, payload };
        if (type === 'Z') {
            msg.txStatus = String.fromCharCode(payload[0]);
        } else if (type === 'C') {
            msg.tag = payload.toString('utf8', 0, payload.length - 1);
        } else if (type === 'E') {
            const fields = {};
            let p = 0;
            while (p < payload.length && payload[p] !== 0) {
                const code = String.fromCharCode(payload[p++]);
                const end = payload.indexOf(0, p);
                fields[code] = payload.toString('utf8', p, end);
                p = end + 1;
            }
            msg.error = fields;
        } else if (type === 'T') {
            const numFields = payload.readInt16BE(0);
            const fields = [];
            let p = 2;
            for (let i = 0; i < numFields; i++) {
                const end = payload.indexOf(0, p);
                const name = payload.toString('utf8', p, end);
                p = end + 1;
                const tableOid = payload.readInt32BE(p);
                const columnAttrNum = payload.readInt16BE(p + 4);
                const typeOid = payload.readInt32BE(p + 6);
                const typeSize = payload.readInt16BE(p + 10);
                const typeModifier = payload.readInt32BE(p + 12);
                const formatCode = payload.readInt16BE(p + 16);
                p += 18;
                fields.push({ name, tableOid, columnAttrNum, typeOid, typeSize, typeModifier, formatCode });
            }
            msg.fields = fields;
        } else if (type === 'D') {
            const numCols = payload.readInt16BE(0);
            const values = [];
            let p = 2;
            for (let i = 0; i < numCols; i++) {
                const len = payload.readInt32BE(p);
                p += 4;
                if (len === -1) {
                    values.push(null);
                } else {
                    values.push(Buffer.from(payload.subarray(p, p + len)));
                    p += len;
                }
            }
            msg.values = values;
        }
        msgs.push(msg);
    }

    return msgs;
}

function buildStartupMessage(user = 'postgres') {
    const pairs = [
        Buffer.from('user\0', 'utf8'), Buffer.from(`${user}\0`, 'utf8'),
        Buffer.from([0])
    ];
    const body = Buffer.concat(pairs);
    const frame = Buffer.alloc(8 + body.length);
    frame.writeInt32BE(8 + body.length, 0);
    frame.writeInt32BE(196608, 4);
    body.copy(frame, 8);
    return frame;
}

function buildParseMessage(stmtName, sql, paramOids = []) {
    const nameBuf = Buffer.from(`${stmtName}\0`, 'utf8');
    const sqlBuf = Buffer.from(`${sql}\0`, 'utf8');
    const oidsBuf = Buffer.alloc(2 + paramOids.length * 4);
    oidsBuf.writeInt16BE(paramOids.length, 0);
    for (let i = 0; i < paramOids.length; i++) {
        oidsBuf.writeInt32BE(paramOids[i], 2 + i * 4);
    }
    const body = Buffer.concat([nameBuf, sqlBuf, oidsBuf]);
    const frame = Buffer.alloc(5 + body.length);
    frame[0] = 'P'.charCodeAt(0);
    frame.writeInt32BE(4 + body.length, 1);
    body.copy(frame, 5);
    return frame;
}

function buildBindMessage(portalName, stmtName, paramFormats, paramValues, resultFormats = []) {
    const pBuf = Buffer.from(`${portalName}\0`, 'utf8');
    const sBuf = Buffer.from(`${stmtName}\0`, 'utf8');

    const fmtBuf = Buffer.alloc(2 + paramFormats.length * 2);
    fmtBuf.writeInt16BE(paramFormats.length, 0);
    for (let i = 0; i < paramFormats.length; i++) {
        fmtBuf.writeInt16BE(paramFormats[i], 2 + i * 2);
    }

    const valChunks = [Buffer.alloc(2)];
    valChunks[0].writeInt16BE(paramValues.length, 0);
    for (const val of paramValues) {
        if (val === null || val === undefined) {
            const len = Buffer.alloc(4);
            len.writeInt32BE(-1, 0);
            valChunks.push(len);
        } else {
            const raw = Buffer.isBuffer(val) ? val : Buffer.from(String(val), 'utf8');
            const len = Buffer.alloc(4);
            len.writeInt32BE(raw.length, 0);
            valChunks.push(len, raw);
        }
    }

    const resFmtBuf = Buffer.alloc(2 + resultFormats.length * 2);
    resFmtBuf.writeInt16BE(resultFormats.length, 0);
    for (let i = 0; i < resultFormats.length; i++) {
        resFmtBuf.writeInt16BE(resultFormats[i], 2 + i * 2);
    }

    const body = Buffer.concat([pBuf, sBuf, fmtBuf, ...valChunks, resFmtBuf]);
    const frame = Buffer.alloc(5 + body.length);
    frame[0] = 'B'.charCodeAt(0);
    frame.writeInt32BE(4 + body.length, 1);
    body.copy(frame, 5);
    return frame;
}

function buildDescribeMessage(kind, name = '') {
    const nameBuf = Buffer.from(`${name}\0`, 'utf8');
    const frame = Buffer.alloc(6 + nameBuf.length);
    frame[0] = 'D'.charCodeAt(0);
    frame.writeInt32BE(5 + nameBuf.length, 1);
    frame[5] = kind.charCodeAt(0);
    nameBuf.copy(frame, 6);
    return frame;
}

function buildExecuteMessage(portalName = '', maxRows = 0) {
    const pBuf = Buffer.from(`${portalName}\0`, 'utf8');
    const frame = Buffer.alloc(9 + pBuf.length);
    frame[0] = 'E'.charCodeAt(0);
    frame.writeInt32BE(8 + pBuf.length, 1);
    pBuf.copy(frame, 5);
    frame.writeInt32BE(maxRows, 5 + pBuf.length);
    return frame;
}

function buildSyncMessage() {
    const frame = Buffer.alloc(5);
    frame[0] = 'S'.charCodeAt(0);
    frame.writeInt32BE(4, 1);
    return frame;
}

function buildQueryMessage(sql) {
    const sqlBuf = Buffer.from(`${sql}\0`, 'utf8');
    const frame = Buffer.alloc(5 + sqlBuf.length);
    frame[0] = 'Q'.charCodeAt(0);
    frame.writeInt32BE(4 + sqlBuf.length, 1);
    sqlBuf.copy(frame, 5);
    return frame;
}

async function sendAndReceive(socket, payload) {
    return new Promise((resolve, reject) => {
        const buffered = [];
        let settled = false;
        const cleanup = () => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            socket.off('written', check);
        };
        const check = () => {
            const drained = socket.drain();
            if (drained.length > 0) buffered.push(drained);
            const all = Buffer.concat(buffered);
            const msgs = parseBackendMessages(all);
            if (msgs.some(m => m.type === 'Z')) {
                cleanup();
                resolve(msgs);
            }
        };
        const timer = setTimeout(() => {
            cleanup();
            reject(new Error('Timed out waiting for ReadyForQuery'));
        }, 5000);
        socket.on('written', check);
        socket.emit('data', payload);
        check();
    });
}

describe('Issue #271: NUMERIC(p,s) catalog/manifest persistence, Session TimeZone, and INTERVAL/NaN wire codecs', () => {
    let tmpDir;
    let socket;

    beforeAll(async () => {
        jest.spyOn(console, 'log').mockImplementation(() => {});
        tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'rel-issue-271-'));

        socket = new MockSocket();
        const session = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
        new ProtocolHandler(
            socket,
            (q, cb, opts) => QueryProxy.execute(q, session, cb, opts),
            session
        );
        await sendAndReceive(socket, buildStartupMessage('postgres'));
    });

    afterAll(async () => {
        await shutdown();
        if (tmpDir && fs.existsSync(tmpDir)) {
            fs.rmSync(tmpDir, { recursive: true, force: true });
        }
        jest.restoreAllMocks();
    });

    describe('ColumnDescriptor and Catalog MANIFEST persistence for NUMERIC(precision, scale)', () => {
        test('persists precision and scale in MANIFEST and reloads accurately', async () => {
            const catDir = path.join(tmpDir, 'cat_persist');
            const catalog1 = new Catalog(catDir);
            await catalog1.open();
            await catalog1.createTable('items', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true, notNull: true },
                { name: 'price', dataType: 'NUMERIC', precision: 10, scale: 2 },
                { name: 'qty', dataType: 'NUMERIC', precision: 6, scale: 0 },
                { name: 'unbounded', dataType: 'NUMERIC' },
                { name: 'tag', dataType: 'VARCHAR', maxLength: 32 }
            ]);
            await catalog1.close();

            const catalog2 = new Catalog(catDir);
            await catalog2.open();
            const table = catalog2.getTable('items');
            const priceCol = table.getColumn('price');
            const qtyCol = table.getColumn('qty');
            const unboundedCol = table.getColumn('unbounded');
            const tagCol = table.getColumn('tag');

            expect(priceCol.precision).toBe(10);
            expect(priceCol.scale).toBe(2);
            expect(priceCol.maxLength).toBeNull();
            expect(computeAttTypmod(priceCol)).toBe(((10 << 16) | 2) + 4);
            expect(formatColumnTypeDisplay(priceCol)).toBe('NUMERIC(10, 2)');

            expect(qtyCol.precision).toBe(6);
            expect(qtyCol.scale).toBe(0);
            expect(computeAttTypmod(qtyCol)).toBe(((6 << 16) | 0) + 4);
            expect(formatColumnTypeDisplay(qtyCol)).toBe('NUMERIC(6, 0)');

            expect(unboundedCol.precision).toBeNull();
            expect(unboundedCol.scale).toBeNull();
            expect(computeAttTypmod(unboundedCol)).toBe(-1);
            expect(formatColumnTypeDisplay(unboundedCol)).toBe('NUMERIC');

            expect(tagCol.maxLength).toBe(32);
            expect(computeAttTypmod(tagCol)).toBe(36);
            expect(formatColumnTypeDisplay(tagCol)).toBe('VARCHAR(32)');
            await catalog2.close();
        });

        test('revives legacy MANIFEST entries storing NUMERIC precision in maxLength', () => {
            const legacyCol = new ColumnDescriptor({
                name: 'legacy_amt',
                dataType: 'NUMERIC',
                maxLength: 12
            });

            expect(legacyCol.precision).toBe(12);
            expect(legacyCol.scale).toBe(0);
            expect(legacyCol.maxLength).toBeNull();
            expect(computeAttTypmod(legacyCol)).toBe(((12 << 16) | 0) + 4);
            expect(formatColumnTypeDisplay(legacyCol)).toBe('NUMERIC(12, 0)');

            const serialized = legacyCol.toJSON();
            expect(serialized.precision).toBe(12);
            expect(serialized.scale).toBe(0);
            expect(serialized.maxLength).toBeUndefined();
        });
    });

    describe('INTERVAL (1186), INTERVAL[] (1187), and NUMERIC NaN (1700) binary wire codecs', () => {
        test('BinaryResultWriter and BinaryParamReader round-trip positive, negative, and fractional INTERVALs', () => {
            const samples = [
                new IntervalValue('P1Y2M3DT4H5M6.125S'),
                new IntervalValue('P-1Y-2M-3DT-4H-5M-6S'),
                new IntervalValue('PT0S'),
                new IntervalValue('1 year 2 mons 3 days 04:05:06.5')
            ];

            for (const iv of samples) {
                const encoded = writeBinaryValue(iv, 1186);
                expect(encoded.length).toBe(16);
                const decoded = readBinaryParam(encoded, 1186);
                expect(decoded).toBeInstanceOf(IntervalValue);
                const reEncoded = writeBinaryValue(decoded, 1186);
                expect(reEncoded.equals(encoded)).toBe(true);
            }

            // Verify exact big-endian field layout: int64 micros, int32 days, int32 months
            const exact = writeBinaryValue(new IntervalValue('P2Y3M4DT1H2M3.5S'), 1186);
            expect(exact.readBigInt64BE(0)).toBe(3_723_500_000n);
            expect(exact.readInt32BE(8)).toBe(4);
            expect(exact.readInt32BE(12)).toBe(27);

            // Length mismatch must fail with SQLSTATE 22P03
            expect(() => readBinaryParam(Buffer.alloc(12), 1186)).toThrow();
            try {
                readBinaryParam(Buffer.alloc(12), 1186);
            } catch (err) {
                expect(err.code).toBe('22P03');
            }
        });

        test('BinaryResultWriter and BinaryParamReader round-trip INTERVAL[] (OID 1187)', () => {
            const arr = new ArrayValue([
                new IntervalValue('P1DT2H'),
                null,
                new IntervalValue('P-3M-1D')
            ], 'INTERVAL');
            const encoded = writeBinaryValue(arr, 1187);
            const decoded = readBinaryParam(encoded, 1187);

            expect(decoded).toBeInstanceOf(ArrayValue);
            expect(decoded.elements.length).toBe(3);
            expect(decoded.elements[0].value).toBe('P1DT2H');
            expect(decoded.elements[1]).toBeNull();
            expect(decoded.elements[2].value).toBe('P-3M-1D');
        });

        test('BinaryParamReader decodes NUMERIC NaN (sign === 0xC000) symmetrically with BinaryResultWriter', () => {
            const encoded = writeBinaryValue(new Decimal(NaN), 1700);
            expect(encoded.length).toBe(8);
            expect(encoded.readUInt16BE(4)).toBe(0xC000);

            const decoded = readBinaryParam(encoded, 1700);
            expect(decoded).toBeInstanceOf(Decimal);
            expect(decoded.isNaN()).toBe(true);
        });

        test('Extended Query protocol round-trips INTERVAL, INTERVAL[], and NUMERIC NaN in binary format', async () => {
            // 1. INTERVAL binary bind + binary result
            const ivBuf = writeBinaryValue(new IntervalValue('P1Y2M3DT4H5M6S'), 1186);
            const ivFrame = Buffer.concat([
                buildParseMessage('s_iv', 'SELECT $1::INTERVAL AS iv', [1186]),
                buildBindMessage('p_iv', 's_iv', [1], [ivBuf], [1]),
                buildDescribeMessage('P', 'p_iv'),
                buildExecuteMessage('p_iv'),
                buildSyncMessage()
            ]);
            const ivMsgs = await sendAndReceive(socket, ivFrame);
            expect(ivMsgs.find(m => m.type === 'E')).toBeUndefined();
            const ivRowDesc = ivMsgs.find(m => m.type === 'T');
            expect(ivRowDesc.fields[0].typeOid).toBe(1186);
            const ivData = ivMsgs.find(m => m.type === 'D');
            expect(ivData.values[0].equals(ivBuf)).toBe(true);

            // 2. INTERVAL[] binary bind + binary result
            const ivArrBuf = writeBinaryValue(
                new ArrayValue([new IntervalValue('P2D'), null, new IntervalValue('PT30M')], 'INTERVAL'),
                1187
            );
            const arrFrame = Buffer.concat([
                buildParseMessage('s_iv_arr', 'SELECT $1::INTERVAL[] AS ivs', [1187]),
                buildBindMessage('p_iv_arr', 's_iv_arr', [1], [ivArrBuf], [1]),
                buildDescribeMessage('P', 'p_iv_arr'),
                buildExecuteMessage('p_iv_arr'),
                buildSyncMessage()
            ]);
            const arrMsgs = await sendAndReceive(socket, arrFrame);
            expect(arrMsgs.find(m => m.type === 'E')).toBeUndefined();
            const arrRowDesc = arrMsgs.find(m => m.type === 'T');
            expect(arrRowDesc.fields[0].typeOid).toBe(1187);
            const arrData = arrMsgs.find(m => m.type === 'D');
            expect(arrData.values[0].equals(ivArrBuf)).toBe(true);

            // 3. NUMERIC NaN binary bind + binary result
            const nanBuf = writeBinaryValue(new Decimal(NaN), 1700);
            const nanFrame = Buffer.concat([
                buildParseMessage('s_nan', 'SELECT $1::NUMERIC AS n', [1700]),
                buildBindMessage('p_nan', 's_nan', [1], [nanBuf], [1]),
                buildDescribeMessage('P', 'p_nan'),
                buildExecuteMessage('p_nan'),
                buildSyncMessage()
            ]);
            const nanMsgs = await sendAndReceive(socket, nanFrame);
            expect(nanMsgs.find(m => m.type === 'E')).toBeUndefined();
            const nanData = nanMsgs.find(m => m.type === 'D');
            expect(nanData.values[0].equals(nanBuf)).toBe(true);
            expect(readBinaryParam(nanData.values[0], 1700).isNaN()).toBe(true);
        });

        test('Simple Query reports TIMESTAMPTZ OID (1184) for NOW()/CURRENT_TIMESTAMP and AT TIME ZONE', async () => {
            await sendAndReceive(socket, buildQueryMessage("SET TimeZone = '+02:00'"));
            const msgs = await sendAndReceive(
                socket,
                buildQueryMessage("SELECT NOW() AS n, CURRENT_TIMESTAMP AS ct, TIMESTAMP '2024-06-15 12:00:00' AT TIME ZONE '+02:00' AS tstz, TIMESTAMPTZ '2024-06-15T12:00:00Z' AT TIME ZONE '+02:00' AS ts")
            );
            expect(msgs.find(m => m.type === 'E')).toBeUndefined();
            const rowDesc = msgs.find(m => m.type === 'T');
            expect(rowDesc.fields.map(f => f.typeOid)).toEqual([1184, 1184, 1184, 1114]);

            const dataRow = msgs.find(m => m.type === 'D');
            expect(dataRow.values[0].toString('utf8')).toMatch(/\+02:00$/);
            expect(dataRow.values[1].toString('utf8')).toMatch(/\+02:00$/);
            expect(dataRow.values[2].toString('utf8')).toBe('2024-06-15T12:00:00.000+02:00');
            expect(dataRow.values[3].toString('utf8')).toBe('2024-06-15T14:00:00.000000');

            // Extended Query text-mode passes column OIDs so MessageBuilder replaces 'T' with ' '
            const extMsgs = await sendAndReceive(socket, Buffer.concat([
                buildParseMessage('s_tz_txt', "SELECT TIMESTAMP '2024-06-15 12:00:00' AT TIME ZONE '+02:00' AS tstz"),
                buildBindMessage('p_tz_txt', 's_tz_txt', [], [], [0]),
                buildDescribeMessage('P', 'p_tz_txt'),
                buildExecuteMessage('p_tz_txt'),
                buildSyncMessage()
            ]));
            expect(extMsgs.find(m => m.type === 'E')).toBeUndefined();
            expect(extMsgs.find(m => m.type === 'D').values[0].toString('utf8')).toBe('2024-06-15 12:00:00.000+02:00');
        });
    });
});
