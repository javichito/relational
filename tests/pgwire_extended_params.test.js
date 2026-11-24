import { jest } from '@jest/globals';
import { EventEmitter } from 'events';
import { ProtocolHandler } from '../networking/pgwire/ProtocolHandler.js';
import { QueryProxy } from '../networking/pgwire/QueryProxy.js';
import { shutdown } from '../execution-engine/index.js';
import { readBinaryParam } from '../networking/pgwire/BinaryParamReader.js';
import { writeBinaryValue } from '../networking/pgwire/BinaryResultWriter.js';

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
 * Parses raw PostgreSQL v3 backend wire messages from a buffer, preserving raw
 * column Buffers on DataRow messages so tests can verify both text and binary results.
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
            msg.errorFields = fields;
        } else if (type === 't') {
            const count = payload.readInt16BE(0);
            const oids = [];
            for (let i = 0; i < count; i++) {
                oids.push(payload.readUInt32BE(2 + i * 4));
            }
            msg.paramCount = count;
            msg.paramOids = oids;
        } else if (type === 'T') {
            const count = payload.readInt16BE(0);
            const fields = [];
            let p = 2;
            for (let i = 0; i < count; i++) {
                const end = payload.indexOf(0, p);
                const name = payload.toString('utf8', p, end);
                p = end + 1;
                const tableOid = payload.readUInt32BE(p);
                const columnAttrNum = payload.readInt16BE(p + 4);
                const typeOid = payload.readUInt32BE(p + 6);
                const typeLen = payload.readInt16BE(p + 10);
                const typeMod = payload.readInt32BE(p + 12);
                const formatCode = payload.readInt16BE(p + 16);
                p += 18;
                fields.push({ name, tableOid, columnAttrNum, typeOid, typeLen, typeMod, formatCode });
            }
            msg.fieldCount = count;
            msg.fields = fields;
        } else if (type === 'D') {
            const count = payload.readInt16BE(0);
            const values = [];
            const rawValues = [];
            let p = 2;
            for (let i = 0; i < count; i++) {
                const len = payload.readInt32BE(p);
                p += 4;
                if (len === -1) {
                    values.push(null);
                    rawValues.push(null);
                } else {
                    const slice = Buffer.from(payload.subarray(p, p + len));
                    rawValues.push(slice);
                    values.push(slice.toString('utf8'));
                    p += len;
                }
            }
            msg.values = values;
            msg.rawValues = rawValues;
        }
        msgs.push(msg);
    }

    return msgs;
}

function buildStartupMessage(user = 'postgres') {
    const body = Buffer.concat([
        Buffer.from([0, 3, 0, 0]),
        Buffer.from('user\0', 'utf8'),
        Buffer.from(`${user}\0`, 'utf8'),
        Buffer.from([0])
    ]);
    const header = Buffer.alloc(4);
    header.writeUInt32BE(4 + body.length, 0);
    return Buffer.concat([header, body]);
}

function buildSimpleQuery(sql) {
    const sqlBuf = Buffer.from(`${sql}\0`, 'utf8');
    const header = Buffer.alloc(5);
    header[0] = 'Q'.charCodeAt(0);
    header.writeUInt32BE(4 + sqlBuf.length, 1);
    return Buffer.concat([header, sqlBuf]);
}

function buildParse(stmtName, sql, paramOids = []) {
    const nameBuf = Buffer.from(`${stmtName}\0`, 'utf8');
    const sqlBuf = Buffer.from(`${sql}\0`, 'utf8');
    const oidsBuf = Buffer.alloc(2 + paramOids.length * 4);
    oidsBuf.writeInt16BE(paramOids.length, 0);
    paramOids.forEach((oid, idx) => oidsBuf.writeUInt32BE(oid, 2 + idx * 4));
    const body = Buffer.concat([nameBuf, sqlBuf, oidsBuf]);
    const header = Buffer.alloc(5);
    header[0] = 'P'.charCodeAt(0);
    header.writeUInt32BE(4 + body.length, 1);
    return Buffer.concat([header, body]);
}

function buildBind(portalName, stmtName, params = [], paramFormatCodes = [], resultFormatCodes = []) {
    const parts = [
        Buffer.from(`${portalName}\0`, 'utf8'),
        Buffer.from(`${stmtName}\0`, 'utf8')
    ];

    const fmtBuf = Buffer.alloc(2 + paramFormatCodes.length * 2);
    fmtBuf.writeInt16BE(paramFormatCodes.length, 0);
    paramFormatCodes.forEach((fc, idx) => fmtBuf.writeInt16BE(fc, 2 + idx * 2));
    parts.push(fmtBuf);

    const cntBuf = Buffer.alloc(2);
    cntBuf.writeInt16BE(params.length, 0);
    parts.push(cntBuf);

    for (const p of params) {
        if (p === null || p === undefined) {
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeInt32BE(-1, 0);
            parts.push(lenBuf);
        } else {
            const valBuf = Buffer.isBuffer(p) ? p : Buffer.from(String(p), 'utf8');
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeInt32BE(valBuf.length, 0);
            parts.push(lenBuf, valBuf);
        }
    }

    const resFmtBuf = Buffer.alloc(2 + resultFormatCodes.length * 2);
    resFmtBuf.writeInt16BE(resultFormatCodes.length, 0);
    resultFormatCodes.forEach((fc, idx) => resFmtBuf.writeInt16BE(fc, 2 + idx * 2));
    parts.push(resFmtBuf);

    const body = Buffer.concat(parts);
    const header = Buffer.alloc(5);
    header[0] = 'B'.charCodeAt(0);
    header.writeUInt32BE(4 + body.length, 1);
    return Buffer.concat([header, body]);
}

function buildDescribe(targetType, name) {
    const body = Buffer.concat([
        Buffer.from([targetType.charCodeAt(0)]),
        Buffer.from(`${name}\0`, 'utf8')
    ]);
    const header = Buffer.alloc(5);
    header[0] = 'D'.charCodeAt(0);
    header.writeUInt32BE(4 + body.length, 1);
    return Buffer.concat([header, body]);
}

function buildExecute(portalName, maxRows = 0) {
    const nameBuf = Buffer.from(`${portalName}\0`, 'utf8');
    const maxBuf = Buffer.alloc(4);
    maxBuf.writeInt32BE(maxRows, 0);
    const body = Buffer.concat([nameBuf, maxBuf]);
    const header = Buffer.alloc(5);
    header[0] = 'E'.charCodeAt(0);
    header.writeUInt32BE(4 + body.length, 1);
    return Buffer.concat([header, body]);
}

function buildClose(targetType, name) {
    const body = Buffer.concat([
        Buffer.from([targetType.charCodeAt(0)]),
        Buffer.from(`${name}\0`, 'utf8')
    ]);
    const header = Buffer.alloc(5);
    header[0] = 'C'.charCodeAt(0);
    header.writeUInt32BE(4 + body.length, 1);
    return Buffer.concat([header, body]);
}

function buildSync() {
    const buf = Buffer.alloc(5);
    buf[0] = 'S'.charCodeAt(0);
    buf.writeUInt32BE(4, 1);
    return buf;
}

function createConnection(customQueryHandler = null) {
    const socket = new MockSocket();
    const session = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
    const handler = new ProtocolHandler(
        socket,
        customQueryHandler || ((q, cb, opts) => QueryProxy.execute(q, session, cb, opts)),
        session
    );
    socket.emit('data', buildStartupMessage('postgres'));
    socket.drain();
    return { socket, session, handler };
}

/**
 * Emits bytes on the mock socket and waits until `expectedZCount` ReadyForQuery ('Z')
 * messages have been written back by ProtocolHandler.
 */
async function sendAndCollect(socket, buffer, expectedZCount = 1, timeoutMs = 5000) {
    return new Promise((resolve, reject) => {
        const collected = [];
        let settled = false;

        const finish = (err, result) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            socket.off('written', onWritten);
            if (err) reject(err);
            else resolve(result);
        };

        const check = () => {
            const chunk = socket.drain();
            if (chunk.length > 0) {
                collected.push(...parseBackendMessages(chunk));
                if (collected.filter(m => m.type === 'Z').length >= expectedZCount) {
                    finish(null, collected);
                }
            }
        };

        const onWritten = () => check();

        const timer = setTimeout(() => {
            finish(new Error(
                `Timed out waiting for ${expectedZCount} ReadyForQuery messages (got ${collected.map(m => m.type).join(',')})`
            ));
        }, timeoutMs);

        socket.on('written', onWritten);
        socket.emit('data', buffer);
        check();
    });
}

/**
 * Convenience helper for unnamed Parse -> Bind -> Describe('P') -> Execute -> Sync.
 */
async function runExtended(socket, sql, params = [], opts = {}) {
    const {
        paramOids = [],
        paramFormatCodes = [],
        resultFormatCodes = [],
        maxRows = 0,
        describePortal = true
    } = opts;
    const frames = [
        buildParse('', sql, paramOids),
        buildBind('', '', params, paramFormatCodes, resultFormatCodes)
    ];
    if (describePortal) {
        frames.push(buildDescribe('P', ''));
    }
    frames.push(buildExecute('', maxRows), buildSync());
    return sendAndCollect(socket, Buffer.concat(frames));
}

const findMsg = (msgs, type) => msgs.find(m => m.type === type);
const findAll = (msgs, type) => msgs.filter(m => m.type === type);

describe('PgWire Extended Query Protocol & Native Typed Parameters (#184)', () => {
    const tablesToClean = [
        'ext_users',
        'ext_sec',
        'ext_types',
        'ext_idx',
        'ext_meta',
        'ext_pipe'
    ];

    async function dropAllTestTables(socket) {
        for (const t of tablesToClean) {
            await sendAndCollect(socket, buildSimpleQuery(`DROP TABLE IF EXISTS ${t};`));
        }
    }

    afterAll(async () => {
        try {
            const { socket } = createConnection();
            await dropAllTestTables(socket);
        } finally {
            await shutdown();
        }
    });

    describe('1. Native $N parameter binding across SQL clauses and DML', () => {
        test('Binds parameters in SELECT, WHERE, IN, BETWEEN, CASE, COALESCE, casts, arithmetic, LIMIT/OFFSET, INSERT, UPDATE, DELETE', async () => {
            const { socket } = createConnection();
            await dropAllTestTables(socket);

            await sendAndCollect(
                socket,
                buildSimpleQuery('CREATE TABLE ext_users (id INTEGER PRIMARY KEY, name VARCHAR(64), score INTEGER, active BOOLEAN);')
            );

            // Single and multi-row INSERT with native parameters (autocommit + transactional)
            const ins1 = await runExtended(
                socket,
                'INSERT INTO ext_users VALUES ($1, $2, $3, $4)',
                ['1', 'Alice', '100', 'true']
            );
            expect(findMsg(ins1, 'E')).toBeUndefined();
            expect(findMsg(ins1, 'C').tag).toBe('INSERT 0 1');

            await sendAndCollect(socket, buildSimpleQuery('BEGIN;'));
            const ins2 = await runExtended(
                socket,
                'INSERT INTO ext_users VALUES ($1, $2, $3, $4), ($5, $6, $7, $8)',
                ['2', 'Bob', '200', 'false', '3', 'Carol', '300', 't']
            );
            expect(findMsg(ins2, 'E')).toBeUndefined();
            expect(findMsg(ins2, 'C').tag).toBe('INSERT 0 2');
            await sendAndCollect(socket, buildSimpleQuery('COMMIT;'));

            // WHERE + arithmetic + CASE + COALESCE + explicit cast
            const sel1 = await runExtended(
                socket,
                'SELECT name, score + $1 AS boosted, CASE WHEN score >= $2 THEN $3 ELSE $4 END AS tier, COALESCE($5, name) AS label FROM ext_users WHERE id IN ($6, $7) ORDER BY id',
                ['10', '200', 'high', 'low', null, '1', '3']
            );
            expect(findMsg(sel1, 'E')).toBeUndefined();
            expect(findAll(sel1, 'D').map(r => r.values)).toEqual([
                ['Alice', '110', 'low', 'Alice'],
                ['Carol', '310', 'high', 'Carol']
            ]);

            // BETWEEN + LIMIT $N OFFSET $M
            const sel2 = await runExtended(
                socket,
                'SELECT id, name FROM ext_users WHERE score BETWEEN $1 AND $2 ORDER BY id LIMIT $3 OFFSET $4',
                ['100', '300', '1', '1']
            );
            expect(findAll(sel2, 'D').map(r => r.values)).toEqual([['2', 'Bob']]);

            // Explicit cast ($1::int) and multiplication/division arithmetic
            const selCast = await runExtended(
                socket,
                'SELECT $1::int * $2::int AS prod, $3::int / $4::int AS quot',
                ['6', '7', '20', '4']
            );
            expect(findMsg(selCast, 'D').values).toEqual(['42', '5']);

            // UNION parameter type propagation across branches
            const selUnion = await runExtended(
                socket,
                'SELECT $1 UNION SELECT id FROM ext_users ORDER BY 1',
                ['99']
            );
            expect(findAll(selUnion, 'D').map(r => r.values[0])).toEqual(['1', '2', '3', '99']);

            // UPDATE ... SET col = $1 WHERE id = $2 RETURNING
            const upd = await runExtended(
                socket,
                'UPDATE ext_users SET score = $1, active = $2 WHERE id = $3 RETURNING id, score, active',
                ['250', 'true', '2']
            );
            expect(findMsg(upd, 'E')).toBeUndefined();
            expect(findMsg(upd, 'C').tag).toBe('UPDATE 1');
            expect(findMsg(upd, 'D').values).toEqual(['2', '250', 'true']);

            // NULL handling: WHERE col = $1 with NULL matches 0 rows; $1 IS NULL matches
            const nullEq = await runExtended(
                socket,
                'SELECT id FROM ext_users WHERE score = $1',
                [null]
            );
            expect(findMsg(nullEq, 'E')).toBeUndefined();
            expect(findAll(nullEq, 'D')).toHaveLength(0);

            const nullIs = await runExtended(
                socket,
                'SELECT $1 IS NULL AS is_null, $2 + 1 AS plus_one',
                [null, null]
            );
            expect(findMsg(nullIs, 'D').values).toEqual(['true', null]);

            // DELETE ... WHERE id = $1 RETURNING
            const del = await runExtended(
                socket,
                'DELETE FROM ext_users WHERE id = $1 RETURNING id, name',
                ['3']
            );
            expect(findMsg(del, 'C').tag).toBe('DELETE 1');
            expect(findMsg(del, 'D').values).toEqual(['3', 'Carol']);

            // Explicit reordered column list INSERT infers param OIDs in column-list order and preserves leading zeros
            const reorderedDesc = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_ins_cols', 'INSERT INTO ext_users (name, id) VALUES ($1, $2)', []),
                    buildDescribe('S', 's_ins_cols'),
                    buildSync()
                ])
            );
            expect(findMsg(reorderedDesc, 't').paramOids).toEqual([1043, 23]);
            const insReordered = await runExtended(
                socket,
                'INSERT INTO ext_users (name, id) VALUES ($1, $2)',
                ['00999', '10']
            );
            expect(findMsg(insReordered, 'C').tag).toBe('INSERT 0 1');

            // Repeated $1 back-patches earlier unconstrained projection type from later WHERE clause
            const repeatDesc = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_rep', 'SELECT $1 AS echoed, name FROM ext_users WHERE id = $1', []),
                    buildDescribe('S', 's_rep'),
                    buildSync()
                ])
            );
            expect(findMsg(repeatDesc, 't').paramOids).toEqual([23]);
            expect(findMsg(repeatDesc, 'T').fields[0].typeOid).toBe(23);
            const repeatExec = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildBind('', 's_rep', ['10']),
                    buildExecute('', 0),
                    buildSync()
                ])
            );
            expect(findMsg(repeatExec, 'D').values).toEqual(['10', '00999']);

            // JOIN ON, GROUP BY ... HAVING, and parameterized subquery
            const joinMsgs = await runExtended(
                socket,
                'SELECT a.name, b.name FROM ext_users a INNER JOIN ext_users b ON a.id = b.id AND a.id = $1',
                ['1']
            );
            expect(findAll(joinMsgs, 'D').map(r => r.values)).toEqual([['Alice', 'Alice']]);

            const groupMsgs = await runExtended(
                socket,
                'SELECT active, COUNT(*) AS cnt FROM ext_users WHERE score IS NOT NULL GROUP BY active HAVING COUNT(*) >= $1',
                ['2']
            );
            expect(findAll(groupMsgs, 'D').map(r => r.values)).toEqual([['true', '2']]);

            const subqMsgs = await runExtended(
                socket,
                'SELECT name FROM ext_users WHERE id IN (SELECT id FROM ext_users WHERE score >= $1) ORDER BY id',
                ['200']
            );
            expect(findAll(subqMsgs, 'D').map(r => r.values[0])).toEqual(['Bob']);

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_users;'));
        });

        test('Coerces text-format parameters across all SQL types and reports overflow/syntax errors cleanly', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE IF EXISTS ext_types;'));
            await sendAndCollect(
                socket,
                buildSimpleQuery(
                    'CREATE TABLE ext_types (' +
                    'id INTEGER PRIMARY KEY, ' +
                    's SMALLINT, ' +
                    'b BIGINT, ' +
                    'r REAL, ' +
                    'd DOUBLE PRECISION, ' +
                    'n NUMERIC(12, 2), ' +
                    'flag BOOLEAN, ' +
                    'dt DATE, ' +
                    'tm TIME, ' +
                    'ts TIMESTAMP, ' +
                    'tstz TIMESTAMPTZ' +
                    ');'
                )
            );

            const ins = await runExtended(
                socket,
                'INSERT INTO ext_types VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)',
                [
                    '1', '-32000', '9007199254740993', '2.5', '3.141592653589793',
                    '123.45', 't', '2025-03-15', '14:30:00', '2025-03-15T14:30:00', '2025-03-15T14:30:00Z'
                ]
            );
            expect(findMsg(ins, 'E')).toBeUndefined();
            expect(findMsg(ins, 'C').tag).toBe('INSERT 0 1');

            const sel = await runExtended(
                socket,
                'SELECT id, s, b, n, flag, dt, tm, ts, tstz FROM ext_types WHERE b = $1 AND flag = $2 AND dt = $3',
                ['9007199254740993', 'true', '2025-03-15']
            );
            expect(findMsg(sel, 'E')).toBeUndefined();
            expect(findMsg(sel, 'D').values).toEqual([
                '1', '-32000', '9007199254740993', '123.45', 'true',
                '2025-03-15', '14:30:00', '2025-03-15 14:30:00', '2025-03-15 14:30:00.000Z'
            ]);

            // Overflow and invalid syntax SQLSTATEs
            const smOverflow = await runExtended(socket, 'SELECT id FROM ext_types WHERE s = $1', ['40000']);
            expect(findMsg(smOverflow, 'E').errorFields.C).toBe('22003');

            const intOverflow = await runExtended(socket, 'SELECT id FROM ext_types WHERE id = $1', ['3000000000']);
            expect(findMsg(intOverflow, 'E').errorFields.C).toBe('22003');

            const badBool = await runExtended(socket, 'SELECT id FROM ext_types WHERE flag = $1', ['maybe']);
            expect(findMsg(badBool, 'E').errorFields.C).toBe('22P02');

            const badDate = await runExtended(socket, 'SELECT id FROM ext_types WHERE dt = $1', ['not-a-date']);
            expect(findMsg(badDate, 'E').errorFields.C).toBe('22007');

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_types;'));
        });

        test('Rejects $0, parameter count mismatches, invalid numeric text, and negative LIMIT/OFFSET with proper SQLSTATEs', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE IF EXISTS ext_users;'));
            await sendAndCollect(socket, buildSimpleQuery('CREATE TABLE ext_users (id INTEGER PRIMARY KEY, name TEXT);'));
            await sendAndCollect(socket, buildSimpleQuery("INSERT INTO ext_users VALUES (1, 'A');"));

            // $0 is rejected with 42P02
            const zeroMsgs = await runExtended(socket, 'SELECT $0', []);
            expect(findMsg(zeroMsgs, 'E').errorFields.C).toBe('42P02');

            // Missing bound parameter -> 08P01
            const missingMsgs = await runExtended(socket, 'SELECT $1, $2', ['only-one']);
            expect(findMsg(missingMsgs, 'E').errorFields.C).toBe('08P01');

            // Extra bound parameter -> 08P01
            const extraMsgs = await runExtended(socket, 'SELECT $1', ['a', 'b']);
            expect(findMsg(extraMsgs, 'E').errorFields.C).toBe('08P01');

            // Invalid integer text for INTEGER column -> 22P02
            const badInt = await runExtended(socket, 'SELECT * FROM ext_users WHERE id = $1', ['not-a-number']);
            expect(findMsg(badInt, 'E').errorFields.C).toBe('22P02');

            // Negative LIMIT -> 2201W, negative OFFSET -> 2201X
            const negLimit = await runExtended(socket, 'SELECT * FROM ext_users LIMIT $1', ['-5']);
            expect(findMsg(negLimit, 'E').errorFields.C).toBe('2201W');

            const negOffset = await runExtended(socket, 'SELECT * FROM ext_users OFFSET $1', ['-1']);
            expect(findMsg(negOffset, 'E').errorFields.C).toBe('2201X');

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_users;'));
        });
    });

    describe('2. Second-order $N injection immunity & leading-zero preservation', () => {
        test('Never re-interpolates $N tokens inside parameter values and resists SQL injection payloads', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE IF EXISTS ext_sec;'));
            await sendAndCollect(
                socket,
                buildSimpleQuery('CREATE TABLE ext_sec (id INTEGER PRIMARY KEY, code VARCHAR(32), note TEXT);')
            );

            // Second-order $2 inside $1 in standalone SELECT
            const sel1 = await runExtended(socket, 'SELECT $1, $2', ['$2', 'INJECTED']);
            expect(findMsg(sel1, 'E')).toBeUndefined();
            expect(findMsg(sel1, 'D').values).toEqual(['$2', 'INJECTED']);

            // Reverse order ($1 inside $2) and embedded '$2' inside text
            const sel2 = await runExtended(socket, 'SELECT $1, $2', ['cost $2 total', "'; DROP TABLE ext_sec; --"]);
            expect(findMsg(sel2, 'D').values).toEqual(['cost $2 total', "'; DROP TABLE ext_sec; --"]);

            // Leading-zero strings and $2/SQL-injection payloads stored verbatim in VARCHAR/TEXT
            const ins = await runExtended(
                socket,
                'INSERT INTO ext_sec VALUES ($1, $2, $3)',
                ['1', '00123', "price $1 or $2'; DROP TABLE ext_sec; --"]
            );
            expect(findMsg(ins, 'E')).toBeUndefined();
            expect(findMsg(ins, 'C').tag).toBe('INSERT 0 1');

            // Lookup by leading-zero string preserves '00123' (never coerced to integer 123)
            const fetch = await runExtended(
                socket,
                'SELECT id, code, note FROM ext_sec WHERE code = $1',
                ['00123']
            );
            expect(findMsg(fetch, 'D').values).toEqual([
                '1',
                '00123',
                "price $1 or $2'; DROP TABLE ext_sec; --"
            ]);

            // Standalone SELECT $1 with '00123' stays '00123'
            const standalone = await runExtended(socket, 'SELECT $1', ['00123']);
            expect(findMsg(standalone, 'D').values).toEqual(['00123']);

            // Verify '123' does NOT match '00123'
            const noMatch = await runExtended(socket, 'SELECT id FROM ext_sec WHERE code = $1', ['123']);
            expect(findAll(noMatch, 'D')).toHaveLength(0);

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_sec;'));
        });
    });

    describe('3. Parameterized index scans and virtual system table queries', () => {
        test('Uses IndexScan for parameterized equality/range predicates and handles NULL parameter cleanly', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE IF EXISTS ext_idx;'));
            await sendAndCollect(
                socket,
                buildSimpleQuery('CREATE TABLE ext_idx (id INTEGER PRIMARY KEY, code VARCHAR(16), label TEXT);')
            );
            await sendAndCollect(socket, buildSimpleQuery('CREATE INDEX idx_ext_code ON ext_idx (code);'));

            for (let i = 1; i <= 15; i++) {
                const code = String(i).padStart(4, '0');
                await runExtended(
                    socket,
                    'INSERT INTO ext_idx VALUES ($1, $2, $3)',
                    [String(i), code, `row-${i}`]
                );
            }
            await sendAndCollect(socket, buildSimpleQuery('ANALYZE ext_idx;'));

            // EXPLAIN confirms IndexScan is selected for parameterized indexed predicate
            const expMsgs = await runExtended(
                socket,
                'EXPLAIN SELECT label FROM ext_idx WHERE code = $1',
                ['0007']
            );
            const plan = findAll(expMsgs, 'D').map(r => r.values[0]).join('\n');
            expect(plan).toContain('IndexScan');

            // Equality lookup via secondary index preserves leading zeros (both col = $1 and $1 = col)
            const eqMsgs = await runExtended(
                socket,
                'SELECT id, code, label FROM ext_idx WHERE code = $1',
                ['0007']
            );
            expect(findAll(eqMsgs, 'D').map(r => r.values)).toEqual([['7', '0007', 'row-7']]);

            const flippedMsgs = await runExtended(
                socket,
                'SELECT id, code, label FROM ext_idx WHERE $1 = code',
                ['0009']
            );
            expect(findAll(flippedMsgs, 'D').map(r => r.values)).toEqual([['9', '0009', 'row-9']]);

            // NULL bound parameter on indexed column returns 0 rows cleanly (no crash)
            const nullIdx = await runExtended(
                socket,
                'SELECT id FROM ext_idx WHERE code = $1',
                [null]
            );
            expect(findMsg(nullIdx, 'E')).toBeUndefined();
            expect(findAll(nullIdx, 'D')).toHaveLength(0);

            // Parameterized range predicate on PK
            const rangeMsgs = await runExtended(
                socket,
                'SELECT id FROM ext_idx WHERE id >= $1 AND id <= $2 ORDER BY id',
                ['5', '7']
            );
            expect(findAll(rangeMsgs, 'D').map(r => r.values[0])).toEqual(['5', '6', '7']);

            // Virtual system table (pg_catalog.pg_class) with native parameter binding
            const virtMsgs = await runExtended(
                socket,
                'SELECT relname, relkind FROM pg_catalog.pg_class WHERE relname = $1',
                ['ext_idx']
            );
            expect(findMsg(virtMsgs, 'E')).toBeUndefined();
            expect(findAll(virtMsgs, 'D').map(r => r.values)).toEqual([['ext_idx', 'r']]);

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_idx;'));
        });

        test('Sees RYOW writeOverlay rows via parameterized IndexScan, SeqScan, and UPDATE inside an MVCC transaction', async () => {
            const { socket: connA } = createConnection();
            const { socket: connB } = createConnection();
            await sendAndCollect(connA, buildSimpleQuery('DROP TABLE IF EXISTS ext_idx;'));
            await sendAndCollect(
                connA,
                buildSimpleQuery('CREATE TABLE ext_idx (id INTEGER PRIMARY KEY, code VARCHAR(16), label TEXT);')
            );
            await sendAndCollect(connA, buildSimpleQuery('CREATE INDEX idx_ext_code ON ext_idx (code);'));

            for (let i = 1; i <= 15; i++) {
                await runExtended(
                    connA,
                    'INSERT INTO ext_idx VALUES ($1, $2, $3)',
                    [String(i), String(i).padStart(4, '0'), `row-${i}`]
                );
            }
            await sendAndCollect(connA, buildSimpleQuery('ANALYZE ext_idx;'));

            // Start MVCC transaction on connA and perform parameterized INSERT + UPDATE
            await runExtended(connA, 'BEGIN', []);
            await runExtended(
                connA,
                'INSERT INTO ext_idx VALUES ($1, $2, $3)',
                ['100', '0100', 'overlay-new']
            );
            const updInTx = await runExtended(
                connA,
                'UPDATE ext_idx SET code = $1, label = $2 WHERE code = $3 RETURNING id, code, label',
                ['0777', 'overlay-upd', '0007']
            );
            expect(findMsg(updInTx, 'E')).toBeUndefined();
            expect(findAll(updInTx, 'D').map(r => r.values)).toEqual([['7', '0777', 'overlay-upd']]);

            // RYOW via parameterized IndexScan: sees inserted and updated index keys, hides superseded key
            const ryowIdxNew = await runExtended(
                connA,
                'SELECT id, code, label FROM ext_idx WHERE code = $1',
                ['0100']
            );
            expect(findAll(ryowIdxNew, 'D').map(r => r.values)).toEqual([['100', '0100', 'overlay-new']]);

            const ryowIdxUpd = await runExtended(
                connA,
                'SELECT id, code, label FROM ext_idx WHERE code = $1',
                ['0777']
            );
            expect(findAll(ryowIdxUpd, 'D').map(r => r.values)).toEqual([['7', '0777', 'overlay-upd']]);

            const ryowIdxOld = await runExtended(
                connA,
                'SELECT id FROM ext_idx WHERE code = $1',
                ['0007']
            );
            expect(findAll(ryowIdxOld, 'D')).toHaveLength(0);

            // RYOW via parameterized SeqScan + chained parameterized UPDATE on uncommitted overlay row
            const ryowSeq = await runExtended(
                connA,
                'SELECT id, code FROM ext_idx WHERE label = $1',
                ['overlay-new']
            );
            expect(findAll(ryowSeq, 'D').map(r => r.values)).toEqual([['100', '0100']]);

            const chainedUpd = await runExtended(
                connA,
                'UPDATE ext_idx SET label = $1 WHERE code = $2 RETURNING id, label',
                ['overlay-chained', '0100']
            );
            expect(findAll(chainedUpd, 'D').map(r => r.values)).toEqual([['100', 'overlay-chained']]);

            // Concurrent session connB must NOT see connA's uncommitted writes before COMMIT
            const isoOld = await runExtended(
                connB,
                'SELECT id, label FROM ext_idx WHERE code = $1',
                ['0007']
            );
            expect(findAll(isoOld, 'D').map(r => r.values)).toEqual([['7', 'row-7']]);

            const isoNew = await runExtended(
                connB,
                'SELECT id FROM ext_idx WHERE code = $1',
                ['0100']
            );
            expect(findAll(isoNew, 'D')).toHaveLength(0);

            // After COMMIT, connB sees all committed changes via parameterized IndexScan
            await runExtended(connA, 'COMMIT', []);
            const afterCommit = await runExtended(
                connB,
                'SELECT id, label FROM ext_idx WHERE code = $1',
                ['0100']
            );
            expect(findAll(afterCommit, 'D').map(r => r.values)).toEqual([['100', 'overlay-chained']]);

            await sendAndCollect(connA, buildSimpleQuery('DROP TABLE ext_idx;'));
        });
    });

    describe('4. Real Describe(S/P), pgjdbc prepareThreshold=1 statement reuse, and Portal suspension', () => {
        test('Describe(S) returns inferred ParameterDescription OIDs and RowDescription or NoData', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE IF EXISTS ext_meta;'));
            await sendAndCollect(
                socket,
                buildSimpleQuery('CREATE TABLE ext_meta (id INTEGER PRIMARY KEY, name TEXT, active BOOLEAN);')
            );

            // 1. SELECT with unspecified client param OIDs -> inferred [INT4(23), BOOL(16)] + RowDescription
            const selDesc = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_sel', 'SELECT id, name, active FROM ext_meta WHERE id = $1 AND active = $2', []),
                    buildDescribe('S', 's_sel'),
                    buildSync()
                ])
            );
            expect(selDesc.map(m => m.type)).toEqual(['1', 't', 'T', 'Z']);
            expect(findMsg(selDesc, 't').paramOids).toEqual([23, 16]);
            const selFields = findMsg(selDesc, 'T').fields;
            expect(selFields.map(f => f.name)).toEqual(['id', 'name', 'active']);
            expect(selFields.map(f => f.typeOid)).toEqual([23, 25, 16]);
            expect(selFields.every(f => f.tableOid > 0)).toBe(true);
            expect(selFields.map(f => f.columnAttrNum)).toEqual([1, 2, 3]);
            expect(selFields.every(f => f.formatCode === 0)).toBe(true);

            // 2. INSERT without RETURNING -> inferred [23, 25, 16] + NoData ('n')
            const insDesc = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_ins', 'INSERT INTO ext_meta VALUES ($1, $2, $3)', []),
                    buildDescribe('S', 's_ins'),
                    buildSync()
                ])
            );
            expect(insDesc.map(m => m.type)).toEqual(['1', 't', 'n', 'Z']);
            expect(findMsg(insDesc, 't').paramOids).toEqual([23, 25, 16]);

            // 3. UPDATE ... RETURNING -> ParameterDescription + RowDescription
            const updRetDesc = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_upd_ret', 'UPDATE ext_meta SET name = $1 WHERE id = $2 RETURNING id, name', []),
                    buildDescribe('S', 's_upd_ret'),
                    buildSync()
                ])
            );
            expect(updRetDesc.map(m => m.type)).toEqual(['1', 't', 'T', 'Z']);
            expect(findMsg(updRetDesc, 't').paramOids).toEqual([25, 23]);
            expect(findMsg(updRetDesc, 'T').fields.map(f => f.name)).toEqual(['id', 'name']);

            // 4. DELETE without RETURNING -> ParameterDescription + NoData
            const delDesc = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_del', 'DELETE FROM ext_meta WHERE id = $1', []),
                    buildDescribe('S', 's_del'),
                    buildSync()
                ])
            );
            expect(delDesc.map(m => m.type)).toEqual(['1', 't', 'n', 'Z']);
            expect(findMsg(delDesc, 't').paramOids).toEqual([23]);

            // 5. SHOW / EXPLAIN / SELECT version() / empty statement
            const showDesc = await sendAndCollect(
                socket,
                Buffer.concat([buildParse('s_show', 'SHOW TABLES', []), buildDescribe('S', 's_show'), buildSync()])
            );
            expect(showDesc.map(m => m.type)).toEqual(['1', 't', 'T', 'Z']);
            expect(findMsg(showDesc, 'T').fields.map(f => f.name)).toEqual(['schema_name', 'table_name']);

            const verDesc = await sendAndCollect(
                socket,
                Buffer.concat([buildParse('s_ver', 'SELECT version()', []), buildDescribe('S', 's_ver'), buildSync()])
            );
            expect(verDesc.map(m => m.type)).toEqual(['1', 't', 'T', 'Z']);
            expect(findMsg(verDesc, 'T').fields.map(f => f.name)).toEqual(['version']);

            const emptyExec = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_empty', '   ', []),
                    buildDescribe('S', 's_empty'),
                    buildBind('', 's_empty', []),
                    buildExecute('', 0),
                    buildSync()
                ])
            );
            expect(emptyExec.map(m => m.type)).toEqual(['1', 't', 'n', '2', 'I', 'Z']);

            // 6. Parse syntax error -> 42601 + discardUntilSync + clean recovery
            const syntaxErr = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_bad', 'SELECT FROM WHERE', []),
                    buildDescribe('S', 's_bad'),
                    buildSync()
                ])
            );
            expect(syntaxErr.map(m => m.type)).toEqual(['E', 'Z']);
            expect(findMsg(syntaxErr, 'E').errorFields.C).toBe('42601');

            // 7. Parse undefined table -> 42P01
            const missingTbl = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_missing', 'SELECT * FROM nonexistent_table_184', []),
                    buildSync()
                ])
            );
            expect(missingTbl.map(m => m.type)).toEqual(['E', 'Z']);
            expect(findMsg(missingTbl, 'E').errorFields.C).toBe('42P01');

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_meta;'));
        });

        test('Supports pgjdbc prepareThreshold=1 named statement reuse without emitting RowDescription on Execute', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE IF EXISTS ext_meta;'));
            await sendAndCollect(
                socket,
                buildSimpleQuery('CREATE TABLE ext_meta (id INTEGER PRIMARY KEY, name TEXT);')
            );
            await sendAndCollect(
                socket,
                buildSimpleQuery("INSERT INTO ext_meta VALUES (1, 'One'), (2, 'Two'), (3, 'Three');")
            );

            // Step 1: Parse named statement S_1 + Describe('S', 'S_1') + Sync
            const prepMsgs = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('S_1', 'SELECT id, name FROM ext_meta WHERE id = $1', []),
                    buildDescribe('S', 'S_1'),
                    buildSync()
                ])
            );
            expect(prepMsgs.map(m => m.type)).toEqual(['1', 't', 'T', 'Z']);
            expect(findMsg(prepMsgs, 't').paramOids).toEqual([23]);

            // Step 2: Execute 1 (Bind + Execute + Sync, NO Describe, NO RowDescription!)
            const exec1 = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildBind('', 'S_1', ['1']),
                    buildExecute('', 0),
                    buildSync()
                ])
            );
            expect(exec1.map(m => m.type)).toEqual(['2', 'D', 'C', 'Z']);
            expect(findMsg(exec1, 'T')).toBeUndefined();
            expect(findMsg(exec1, 'D').values).toEqual(['1', 'One']);

            // Step 3: Execute 2 reusing S_1 with a different text parameter
            const exec2 = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildBind('', 'S_1', ['2']),
                    buildExecute('', 0),
                    buildSync()
                ])
            );
            expect(exec2.map(m => m.type)).toEqual(['2', 'D', 'C', 'Z']);
            expect(findMsg(exec2, 'T')).toBeUndefined();
            expect(findMsg(exec2, 'D').values).toEqual(['2', 'Two']);

            // Step 4: Execute 3 reusing S_1 with a BINARY INT4 parameter even though Parse sent OID 0
            const binId = Buffer.alloc(4);
            binId.writeInt32BE(3, 0);
            const exec3 = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildBind('', 'S_1', [binId], [1], [1, 0]),
                    buildExecute('', 0),
                    buildSync()
                ])
            );
            expect(exec3.map(m => m.type)).toEqual(['2', 'D', 'C', 'Z']);
            const row3 = findMsg(exec3, 'D');
            expect(row3.rawValues[0].readInt32BE(0)).toBe(3);
            expect(row3.values[1]).toBe('Three');

            // Step 5: Close S_1 and verify subsequent Bind fails with 26000
            const closeMsgs = await sendAndCollect(
                socket,
                Buffer.concat([buildClose('S', 'S_1'), buildSync()])
            );
            expect(closeMsgs.map(m => m.type)).toEqual(['3', 'Z']);

            const afterClose = await sendAndCollect(
                socket,
                Buffer.concat([buildBind('', 'S_1', ['1']), buildSync()])
            );
            expect(findMsg(afterClose, 'E').errorFields.C).toBe('26000');

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_meta;'));
        });

        test('Supports portal suspension with Execute(maxRows > 0) and PortalSuspended (s)', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE IF EXISTS ext_meta;'));
            await sendAndCollect(socket, buildSimpleQuery('CREATE TABLE ext_meta (id INTEGER PRIMARY KEY);'));
            await sendAndCollect(
                socket,
                buildSimpleQuery('INSERT INTO ext_meta VALUES (1), (2), (3), (4), (5);')
            );

            // Page 1: fetch 2 of 5 -> PortalSuspended ('s')
            const page1 = await sendAndCollect(
                socket,
                Buffer.concat([
                    buildParse('s_page', 'SELECT id FROM ext_meta ORDER BY id', []),
                    buildBind('p_page', 's_page', []),
                    buildExecute('p_page', 2),
                    buildSync()
                ])
            );
            expect(page1.map(m => m.type)).toEqual(['1', '2', 'D', 'D', 's', 'Z']);
            expect(findAll(page1, 'D').map(r => r.values[0])).toEqual(['1', '2']);

            // Page 2: fetch next 2 -> PortalSuspended ('s')
            const page2 = await sendAndCollect(
                socket,
                Buffer.concat([buildExecute('p_page', 2), buildSync()])
            );
            expect(page2.map(m => m.type)).toEqual(['D', 'D', 's', 'Z']);
            expect(findAll(page2, 'D').map(r => r.values[0])).toEqual(['3', '4']);

            // Page 3: fetch final 1 -> CommandComplete ('C')
            const page3 = await sendAndCollect(
                socket,
                Buffer.concat([buildExecute('p_page', 2), buildSync()])
            );
            expect(page3.map(m => m.type)).toEqual(['D', 'C', 'Z']);
            expect(findAll(page3, 'D').map(r => r.values[0])).toEqual(['5']);

            // Re-executing an already-completed portal emits 0 rows + CommandComplete without re-running
            const page4 = await sendAndCollect(
                socket,
                Buffer.concat([buildExecute('p_page', 0), buildSync()])
            );
            expect(page4.map(m => m.type)).toEqual(['C', 'Z']);
            expect(findMsg(page4, 'C').tag).toBe('SELECT 0');

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_meta;'));
        });
    });

    describe('5. Binary parameters and binary result encoding (binaryTransfer=true)', () => {
        test('Round-trips all PostgreSQL binary types and honors Describe(P) result format codes', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE IF EXISTS ext_types;'));
            await sendAndCollect(
                socket,
                buildSimpleQuery(
                    'CREATE TABLE ext_types (' +
                    'id INTEGER PRIMARY KEY, ' +
                    's SMALLINT, ' +
                    'b BIGINT, ' +
                    'r REAL, ' +
                    'd DOUBLE PRECISION, ' +
                    'n NUMERIC(12, 4), ' +
                    'flag BOOLEAN, ' +
                    'dt DATE, ' +
                    'tm TIME, ' +
                    'ts TIMESTAMP, ' +
                    'tstz TIMESTAMPTZ, ' +
                    'txt VARCHAR(64)' +
                    ');'
                )
            );

            // Binary-encode every parameter
            const pId = writeBinaryValue(1, 23);
            const pSmall = writeBinaryValue(-32000, 21);
            const pBig = writeBinaryValue(9007199254740993n, 20);
            const pReal = writeBinaryValue(1.5, 700);
            const pDouble = writeBinaryValue(3.141592653589793, 701);
            const pNum = writeBinaryValue('-12345.6789', 1700);
            const pBool = writeBinaryValue(true, 16);
            const pDate = writeBinaryValue('2026-06-12', 1082);
            const pTime = writeBinaryValue('14:35:09.123456', 1083);
            // Pre-2000 negative timestamp offset to verify Euclidean floor division
            const pTs = writeBinaryValue('1999-12-31T23:59:59.500000', 1114);
            const pTstz = writeBinaryValue('2026-06-12T12:00:00.000Z', 1184);
            const pTxt = Buffer.from('00789', 'utf8');

            const insMsgs = await runExtended(
                socket,
                'INSERT INTO ext_types VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)',
                [pId, pSmall, pBig, pReal, pDouble, pNum, pBool, pDate, pTime, pTs, pTstz, pTxt],
                {
                    // Pass OID 0 for all params so Binder infers every column OID!
                    paramOids: [],
                    paramFormatCodes: [1]
                }
            );
            expect(findMsg(insMsgs, 'E')).toBeUndefined();
            expect(findMsg(insMsgs, 'C').tag).toBe('INSERT 0 1');

            // Fetch all columns with resultFormatCodes = [1] (all binary)
            const binSel = await runExtended(
                socket,
                'SELECT id, s, b, r, d, n, flag, dt, tm, ts, tstz, txt FROM ext_types WHERE id = $1',
                [pId],
                {
                    paramFormatCodes: [1],
                    resultFormatCodes: [1]
                }
            );
            expect(findMsg(binSel, 'E')).toBeUndefined();

            // Describe('P') must report formatCode = 1 for every column
            const rowDesc = findMsg(binSel, 'T');
            expect(rowDesc.fields.every(f => f.formatCode === 1)).toBe(true);

            const raw = findMsg(binSel, 'D').rawValues;
            expect(readBinaryParam(raw[0], 23)).toBe(1);
            expect(readBinaryParam(raw[1], 21)).toBe(-32000);
            expect(readBinaryParam(raw[2], 20)).toBe(9007199254740993n);
            expect(readBinaryParam(raw[3], 700)).toBeCloseTo(1.5, 5);
            expect(readBinaryParam(raw[4], 701)).toBe(3.141592653589793);
            expect(readBinaryParam(raw[5], 1700).toString()).toBe('-12345.6789');
            expect(readBinaryParam(raw[6], 16)).toBe(true);
            expect(readBinaryParam(raw[7], 1082).toString()).toBe('2026-06-12');
            expect(readBinaryParam(raw[8], 1083).toString()).toBe('14:35:09.123456');
            expect(readBinaryParam(raw[9], 1114).toString()).toBe('1999-12-31T23:59:59.500000');
            expect(readBinaryParam(raw[10], 1184).toString()).toBe('2026-06-12T12:00:00.000Z');
            expect(raw[11].toString('utf8')).toBe('00789');

            // Mixed per-column result format codes [1, 0, 1] + NULL in binary mode
            await runExtended(
                socket,
                'INSERT INTO ext_types (id, txt, flag) VALUES ($1, $2, $3)',
                ['2', null, 'false']
            );
            const mixedSel = await runExtended(
                socket,
                'SELECT id, txt, flag FROM ext_types WHERE id = $1',
                ['2'],
                { resultFormatCodes: [1, 0, 1] }
            );
            expect(findMsg(mixedSel, 'T').fields.map(f => f.formatCode)).toEqual([1, 0, 1]);
            const mixedRow = findMsg(mixedSel, 'D');
            expect(mixedRow.rawValues[0].readInt32BE(0)).toBe(2);
            expect(mixedRow.rawValues[1]).toBeNull();
            expect(mixedRow.rawValues[2]).toEqual(Buffer.from([0]));

            // Binary NUMERIC zero and tiny fraction round-trip
            const zeroNum = writeBinaryValue('0', 1700);
            expect(readBinaryParam(zeroNum, 1700).toString()).toBe('0');
            const tinyNum = writeBinaryValue('0.0000001', 1700);
            expect(readBinaryParam(tinyNum, 1700).toFixed()).toBe('0.0000001');

            // Binary parameter with no OID on unconstrained SELECT $1 -> 08P01
            const noOidErr = await runExtended(
                socket,
                'SELECT $1',
                [pId],
                { paramOids: [0], paramFormatCodes: [1] }
            );
            expect(findMsg(noOidErr, 'E').errorFields.C).toBe('08P01');

            // Binary parameter with invalid byte length -> 22P03
            const badLenErr = await runExtended(
                socket,
                'SELECT $1',
                [Buffer.alloc(2)],
                { paramOids: [23], paramFormatCodes: [1] }
            );
            expect(findMsg(badLenErr, 'E').errorFields.C).toBe('22P03');

            // Binary-in / text-out wire representation (BOOL, INT8, DATE, TIMESTAMP, TIMESTAMPTZ)
            const txtOutBool = await runExtended(socket, 'SELECT $1', [Buffer.from([1])], {
                paramOids: [16], paramFormatCodes: [1]
            });
            expect(findMsg(txtOutBool, 'D').values[0]).toBe('true');

            const txtOutTs = await runExtended(socket, 'SELECT $1', [writeBinaryValue('2026-06-12T12:00:00', 1114)], {
                paramOids: [1114], paramFormatCodes: [1]
            });
            expect(findMsg(txtOutTs, 'D').values[0]).toBe('2026-06-12 12:00:00');

            const txtOutTstz = await runExtended(socket, 'SELECT $1', [writeBinaryValue('2026-06-12T12:00:00.000Z', 1184)], {
                paramOids: [1184], paramFormatCodes: [1]
            });
            expect(findMsg(txtOutTstz, 'D').values[0]).toBe('2026-06-12 12:00:00.000Z');

            // Cross-integer assignment coercion (int8/int2 into INTEGER/SMALLINT) for pgjdbc setLong compatibility
            const crossIntIns = await runExtended(
                socket,
                'INSERT INTO ext_types (id, s, b) VALUES ($1, $2, $3)',
                [writeBinaryValue(99n, 20), writeBinaryValue(123n, 20), writeBinaryValue(456, 23)],
                { paramOids: [20, 20, 23], paramFormatCodes: [1] }
            );
            expect(findMsg(crossIntIns, 'E')).toBeUndefined();
            expect(findMsg(crossIntIns, 'C').tag).toBe('INSERT 0 1');

            const crossIntOverflow = await runExtended(
                socket,
                'INSERT INTO ext_types (id, s) VALUES ($1, $2)',
                [writeBinaryValue(3000000000n, 20), writeBinaryValue(1n, 20)],
                { paramOids: [20, 20], paramFormatCodes: [1] }
            );
            expect(findMsg(crossIntOverflow, 'E').errorFields.C).toBe('22003');

            // Failed transaction state transitions cleanly on Parse error and recovers on Extended ROLLBACK
            const txBegin = await runExtended(socket, 'BEGIN', []);
            expect(findMsg(txBegin, 'Z').txStatus).toBe('T');
            const txParseErr = await runExtended(socket, 'SELECT * FROM no_such_table_tx', []);
            expect(findMsg(txParseErr, 'E').errorFields.C).toBe('42P01');
            expect(findMsg(txParseErr, 'Z').txStatus).toBe('E');
            const txAborted = await runExtended(socket, 'SELECT 1', []);
            expect(findMsg(txAborted, 'E').errorFields.C).toBe('25P02');
            expect(findMsg(txAborted, 'Z').txStatus).toBe('E');
            const txRb = await runExtended(socket, 'ROLLBACK', []);
            expect(findMsg(txRb, 'C').tag).toBe('ROLLBACK');
            expect(findMsg(txRb, 'Z').txStatus).toBe('I');

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_types;'));
        });
    });

    describe('6. Simple Query (Q) pipelining serialization', () => {
        test('Executes pipelined transactional Simple Queries in strict FIFO order without interleaving', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE IF EXISTS ext_pipe;'));
            await sendAndCollect(socket, buildSimpleQuery('CREATE TABLE ext_pipe (id INTEGER PRIMARY KEY, val TEXT);'));

            const pipelined = Buffer.concat([
                buildSimpleQuery('BEGIN;'),
                buildSimpleQuery("INSERT INTO ext_pipe VALUES (1, 'first');"),
                buildSimpleQuery("INSERT INTO ext_pipe VALUES (2, 'second');"),
                buildSimpleQuery('COMMIT;'),
                buildSimpleQuery('SELECT id, val FROM ext_pipe ORDER BY id;')
            ]);

            const msgs = await sendAndCollect(socket, pipelined, 5);
            expect(findMsg(msgs, 'E')).toBeUndefined();
            expect(findAll(msgs, 'C').map(m => m.tag)).toEqual([
                'BEGIN',
                'INSERT 0 1',
                'INSERT 0 1',
                'COMMIT',
                'SELECT 2'
            ]);
            expect(findAll(msgs, 'Z').map(m => m.txStatus)).toEqual(['T', 'T', 'T', 'I', 'I']);
            expect(findAll(msgs, 'D').map(m => m.values)).toEqual([
                ['1', 'first'],
                ['2', 'second']
            ]);

            await sendAndCollect(socket, buildSimpleQuery('DROP TABLE ext_pipe;'));
        });

        test('Serializes overlapping async Simple Queries so max in-flight concurrency is 1', async () => {
            let inFlight = 0;
            let maxInFlight = 0;
            const started = [];
            const delays = { 'Q1': 25, 'Q2': 10, 'Q3': 1 };

            const { socket } = createConnection((query, cb) => {
                inFlight++;
                maxInFlight = Math.max(maxInFlight, inFlight);
                started.push(query);
                setTimeout(() => {
                    inFlight--;
                    cb(null, {
                        column_names: ['q'],
                        column_types: ['TEXT'],
                        rows: [[query]],
                        command: 'SELECT 1'
                    });
                }, delays[query] ?? 5);
            });

            const pipeline = Buffer.concat([
                buildSimpleQuery('Q1'),
                buildSimpleQuery('Q2'),
                buildSimpleQuery('Q3')
            ]);

            const msgs = await sendAndCollect(socket, pipeline, 3);
            expect(maxInFlight).toBe(1);
            expect(started).toEqual(['Q1', 'Q2', 'Q3']);
            expect(findAll(msgs, 'D').map(m => m.values[0])).toEqual(['Q1', 'Q2', 'Q3']);
        });
    });

    describe('7. Debug-gated PgWire query logging (PG_WIRE_DEBUG)', () => {
        const originalDebugEnv = process.env.PG_WIRE_DEBUG;

        afterEach(() => {
            if (originalDebugEnv === undefined) {
                delete process.env.PG_WIRE_DEBUG;
            } else {
                process.env.PG_WIRE_DEBUG = originalDebugEnv;
            }
            jest.restoreAllMocks();
        });

        test('Emits zero per-query console.log output by default and logs only SQL (never bound params) when PG_WIRE_DEBUG=true', async () => {
            const logSpy = jest.spyOn(console, 'log').mockImplementation(() => {});

            delete process.env.PG_WIRE_DEBUG;
            const { socket: silentSocket } = createConnection();
            await sendAndCollect(silentSocket, buildSimpleQuery('SELECT 1;'));
            await runExtended(silentSocket, 'SELECT $1', ['super-secret-password']);
            expect(logSpy).not.toHaveBeenCalled();

            process.env.PG_WIRE_DEBUG = 'true';
            const { socket: debugSocket } = createConnection();
            await sendAndCollect(debugSocket, buildSimpleQuery('SELECT 2;'));
            await runExtended(debugSocket, 'SELECT $1', ['super-secret-password']);

            const allLogs = logSpy.mock.calls.map(args => args.join(' ')).join('\n');
            expect(allLogs).toContain('PGWire Query: SELECT 2;');
            expect(allLogs).toContain('PGWire Execute: SELECT $1');
            expect(allLogs).not.toContain('super-secret-password');
        });
    });
});
