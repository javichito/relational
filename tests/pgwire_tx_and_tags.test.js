import fs from 'fs';
import os from 'os';
import path from 'path';
import { EventEmitter } from 'events';

/**
 * In-memory duplex-like mock socket for testing ProtocolHandler without TCP port binding.
 */
class MockSocket extends EventEmitter {
    constructor() {
        super();
        this.chunks = [];
        this.ended = false;
    }

    write(buf) {
        this.chunks.push(Buffer.isBuffer(buf) ? buf : Buffer.from(buf));
        return true;
    }

    end() {
        this.ended = true;
        this.emit('end');
    }

    consumeOutput() {
        const all = Buffer.concat(this.chunks);
        this.chunks = [];
        return all;
    }
}

/**
 * Builds a PgWire StartupMessage (protocol 3.0) with key-value parameters.
 * @param {Object<string, string>} params
 * @returns {Buffer}
 */
function buildStartupMessage(params = { user: 'postgres', database: 'relational' }) {
    const parts = [];
    for (const [k, v] of Object.entries(params)) {
        parts.push(Buffer.from(`${k}\0${v}\0`, 'utf8'));
    }
    parts.push(Buffer.from('\0'));
    const body = Buffer.concat(parts);
    const header = Buffer.alloc(8);
    header.writeUInt32BE(8 + body.length, 0);
    header.writeUInt32BE(196608, 4);
    return Buffer.concat([header, body]);
}

/**
 * Builds a PgWire frontend message frame: type (1 byte) + int32 length + payload.
 * @param {string} type
 * @param {Buffer} payload
 * @returns {Buffer}
 */
function buildFrame(type, payload) {
    const header = Buffer.alloc(5);
    header.write(type, 0);
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Builds a Simple Query ('Q') message.
 * @param {string} sql
 * @returns {Buffer}
 */
function buildSimpleQuery(sql) {
    return buildFrame('Q', Buffer.from(sql + '\0', 'utf8'));
}

/**
 * Builds an Extended Query Parse/Bind/Execute/Sync sequence for a SQL string.
 * @param {string} sql
 * @param {number[]} paramOids
 * @param {number[]} formatCodes
 * @param {(Buffer|string|null)[]} params
 * @returns {Buffer}
 */
function buildExtendedQuery(sql, paramOids = [], formatCodes = [], params = []) {
    const oidBufs = paramOids.map(oid => {
        const b = Buffer.alloc(4);
        b.writeUInt32BE(oid, 0);
        return b;
    });
    const oidCount = Buffer.alloc(2);
    oidCount.writeInt16BE(paramOids.length, 0);
    const parsePayload = Buffer.concat([
        Buffer.from('\0', 'utf8'),
        Buffer.from(sql + '\0', 'utf8'),
        oidCount,
        ...oidBufs
    ]);

    const fcCount = Buffer.alloc(2);
    fcCount.writeInt16BE(formatCodes.length, 0);
    const fcBufs = formatCodes.map(fc => {
        const b = Buffer.alloc(2);
        b.writeInt16BE(fc, 0);
        return b;
    });
    const pCount = Buffer.alloc(2);
    pCount.writeInt16BE(params.length, 0);
    const pBufs = params.map(val => {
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
    const resFmt = Buffer.alloc(2);
    resFmt.writeInt16BE(0, 0);
    const bindPayload = Buffer.concat([
        Buffer.from('\0\0', 'utf8'),
        fcCount,
        ...fcBufs,
        pCount,
        ...pBufs,
        resFmt
    ]);

    const execHeader = Buffer.alloc(5);
    execHeader.writeUInt8(0, 0);
    execHeader.writeInt32BE(0, 1);

    return Buffer.concat([
        buildFrame('P', parsePayload),
        buildFrame('B', bindPayload),
        buildFrame('D', Buffer.from('P\0', 'utf8')),
        buildFrame('E', execHeader),
        buildFrame('S', Buffer.alloc(0))
    ]);
}

/**
 * Parses backend PgWire messages from a Buffer, including ErrorResponse fields.
 * @param {Buffer} buf
 * @returns {Array<Object>}
 */
function parseBackendMessages(buf) {
    const messages = [];
    let offset = 0;
    while (offset + 5 <= buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readUInt32BE(offset + 1);
        const end = offset + 1 + length;
        if (end > buf.length) break;
        const payload = buf.subarray(offset + 5, end);

        if (type === 'D') {
            const numCols = payload.readInt16BE(0);
            let p = 2;
            const values = [];
            for (let i = 0; i < numCols; i++) {
                const colLen = payload.readInt32BE(p);
                p += 4;
                if (colLen === -1) {
                    values.push(null);
                } else {
                    values.push(payload.toString('utf8', p, p + colLen));
                    p += colLen;
                }
            }
            messages.push({ type, values });
        } else if (type === 'C') {
            messages.push({ type, tag: payload.toString('utf8', 0, payload.length - 1) });
        } else if (type === 'Z') {
            messages.push({ type, status: String.fromCharCode(payload[0]) });
        } else if (type === 'E') {
            const errorFields = {};
            let pos = 0;
            while (pos < payload.length) {
                const fieldType = String.fromCharCode(payload[pos]);
                if (fieldType === '\0') break;
                pos++;
                const nullPos = payload.indexOf(0, pos);
                errorFields[fieldType] = payload.toString('utf8', pos, nullPos);
                pos = nullPos + 1;
            }
            messages.push({ type, errorFields });
        } else {
            messages.push({ type });
        }
        offset = end;
    }
    return messages;
}

describe('PgWire Failed Transaction State (#142) and DML Command Tags (#130) [In-Process]', () => {
    let tempDir;
    let ProtocolHandler;
    let QueryProxy;
    let shutdown;

    /**
     * Creates an authenticated ProtocolHandler with a MockSocket and completes Startup.
     * @returns {{ socket: MockSocket, session: Object, handler: Object }}
     */
    function createConnection() {
        const socket = new MockSocket();
        const session = { transaction: null };
        const handler = new ProtocolHandler(
            socket,
            (query, cb, options) => QueryProxy.execute(query, session, cb, options),
            session
        );
        socket.emit('data', buildStartupMessage());
        socket.consumeOutput();
        return { socket, session, handler };
    }

    /**
     * Sends a protocol buffer and waits for ReadyForQuery ('Z').
     * @param {MockSocket} socket
     * @param {Buffer} frameBuf
     * @returns {Promise<Array<Object>>}
     */
    function sendAndCollect(socket, frameBuf) {
        return new Promise((resolve, reject) => {
            const origWrite = socket.write.bind(socket);
            const timer = setTimeout(() => {
                socket.write = origWrite;
                reject(new Error('Timed out waiting for ReadyForQuery'));
            }, 5000);

            socket.write = (buf) => {
                const ok = origWrite(buf);
                const all = Buffer.concat(socket.chunks);
                const msgs = parseBackendMessages(all);
                if (msgs.some(m => m.type === 'Z')) {
                    clearTimeout(timer);
                    socket.write = origWrite;
                    socket.consumeOutput();
                    resolve(msgs);
                }
                return ok;
            };

            socket.emit('data', frameBuf);
        });
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-pgwire-tx-tags-'));
        process.env.DATA_DIR = tempDir;

        ({ ProtocolHandler } = await import('../networking/pgwire/ProtocolHandler.js'));
        ({ QueryProxy } = await import('../networking/pgwire/QueryProxy.js'));
        ({ shutdown } = await import('../execution-engine/index.js'));

        const conn = createConnection();
        await sendAndCollect(conn.socket, buildSimpleQuery('CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, qty INTEGER);'));
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    test('#130: INSERT, UPDATE, UPDATE RETURNING, DELETE, DELETE RETURNING emit exact row-count tags', async () => {
        const { socket } = createConnection();

        const ins1 = await sendAndCollect(socket, buildSimpleQuery("INSERT INTO items VALUES (1, 'one', 10);"));
        expect(ins1.find(m => m.type === 'C').tag).toBe('INSERT 0 1');

        const ins2 = await sendAndCollect(socket, buildSimpleQuery("INSERT INTO items VALUES (2, 'two', 20), (3, 'three', 30);"));
        expect(ins2.find(m => m.type === 'C').tag).toBe('INSERT 0 2');

        await sendAndCollect(socket, buildSimpleQuery('BEGIN;'));
        const insTx = await sendAndCollect(socket, buildSimpleQuery("INSERT INTO items VALUES (4, 'four', 40);"));
        expect(insTx.find(m => m.type === 'C').tag).toBe('INSERT 0 1');
        expect(insTx.find(m => m.type === 'Z').status).toBe('T');
        await sendAndCollect(socket, buildSimpleQuery('COMMIT;'));

        const upd0 = await sendAndCollect(socket, buildSimpleQuery('UPDATE items SET qty = 0 WHERE id = 999;'));
        expect(upd0.find(m => m.type === 'C').tag).toBe('UPDATE 0');

        const upd2 = await sendAndCollect(socket, buildSimpleQuery('UPDATE items SET qty = qty + 5 WHERE id <= 2;'));
        expect(upd2.find(m => m.type === 'C').tag).toBe('UPDATE 2');

        const updRet = await sendAndCollect(socket, buildSimpleQuery('UPDATE items SET qty = 100 WHERE id >= 3 RETURNING id, qty;'));
        expect(updRet.filter(m => m.type === 'D')).toHaveLength(2);
        expect(updRet.find(m => m.type === 'C').tag).toBe('UPDATE 2');

        const del0 = await sendAndCollect(socket, buildSimpleQuery('DELETE FROM items WHERE id = 999;'));
        expect(del0.find(m => m.type === 'C').tag).toBe('DELETE 0');

        const delRet = await sendAndCollect(socket, buildSimpleQuery('DELETE FROM items WHERE id >= 3 RETURNING id;'));
        expect(delRet.filter(m => m.type === 'D')).toHaveLength(2);
        expect(delRet.find(m => m.type === 'C').tag).toBe('DELETE 2');

        const delRem = await sendAndCollect(socket, buildSimpleQuery('DELETE FROM items;'));
        expect(delRem.find(m => m.type === 'C').tag).toBe('DELETE 2');
    });

    test('#130: Extended query protocol preserves DML command tags', async () => {
        const { socket } = createConnection();

        const ins = await sendAndCollect(socket, buildExtendedQuery(
            'INSERT INTO items VALUES ($1, $2, $3), ($4, $5, $6)',
            [], [], ['10', 'ten', '1', '11', 'eleven', '2']
        ));
        expect(ins.find(m => m.type === 'C').tag).toBe('INSERT 0 2');

        const upd = await sendAndCollect(socket, buildExtendedQuery(
            'UPDATE items SET qty = $1 WHERE id = $2 RETURNING id',
            [], [], ['99', '10']
        ));
        expect(upd.filter(m => m.type === 'D')).toHaveLength(1);
        expect(upd.find(m => m.type === 'C').tag).toBe('UPDATE 1');

        const del = await sendAndCollect(socket, buildExtendedQuery(
            'DELETE FROM items WHERE id >= $1',
            [], [], ['10']
        ));
        expect(del.find(m => m.type === 'C').tag).toBe('DELETE 2');
    });

    test('#142: Simple Query failed transaction transitions T -> E, rejects with 25P02, and ROLLBACK/COMMIT restore I', async () => {
        const { socket, session } = createConnection();
        await sendAndCollect(socket, buildSimpleQuery("INSERT INTO items VALUES (100, 'seed', 1);"));

        // Outside tx error stays 'I'
        const outsideErr = await sendAndCollect(socket, buildSimpleQuery('SELECT 1 / 0;'));
        expect(outsideErr.find(m => m.type === 'E').errorFields.C).toBe('22012');
        expect(outsideErr.find(m => m.type === 'Z').status).toBe('I');

        // Enter tx -> write -> fail -> verify 'E' -> 25P02 -> ROLLBACK
        expect((await sendAndCollect(socket, buildSimpleQuery('BEGIN;'))).find(m => m.type === 'Z').status).toBe('T');
        expect((await sendAndCollect(socket, buildSimpleQuery("INSERT INTO items VALUES (101, 'tmp', 2);"))).find(m => m.type === 'Z').status).toBe('T');

        const dupErr = await sendAndCollect(socket, buildSimpleQuery("INSERT INTO items VALUES (100, 'dup', 3);"));
        expect(dupErr.find(m => m.type === 'E')).toBeDefined();
        expect(dupErr.find(m => m.type === 'Z').status).toBe('E');
        expect(session.transaction).not.toBeNull();
        expect(session.transaction.failed).toBe(true);

        const ignored = await sendAndCollect(socket, buildSimpleQuery('SELECT * FROM items;'));
        expect(ignored.find(m => m.type === 'E').errorFields.C).toBe('25P02');
        expect(ignored.find(m => m.type === 'E').errorFields.M).toBe('current transaction is aborted, commands ignored until end of transaction block');
        expect(ignored.find(m => m.type === 'Z').status).toBe('E');

        const verAborted = await sendAndCollect(socket, buildSimpleQuery('SELECT version();'));
        expect(verAborted.find(m => m.type === 'E').errorFields.C).toBe('25P02');
        expect(verAborted.find(m => m.type === 'Z').status).toBe('E');

        const rb = await sendAndCollect(socket, buildSimpleQuery('ROLLBACK;'));
        expect(rb.find(m => m.type === 'C').tag).toBe('ROLLBACK');
        expect(rb.find(m => m.type === 'Z').status).toBe('I');
        expect(session.transaction).toBeNull();

        // Now test PhysicalUpdate failure -> COMMIT in failed state -> returns ROLLBACK tag and 'I'
        await sendAndCollect(socket, buildSimpleQuery("SET application_name = 'stable';"));
        await sendAndCollect(socket, buildSimpleQuery('BEGIN;'));
        await sendAndCollect(socket, buildSimpleQuery("SET application_name = 'aborted_tx';"));
        const updErr = await sendAndCollect(socket, buildSimpleQuery('UPDATE items SET name = NULL WHERE id = 100;'));
        expect(updErr.find(m => m.type === 'E')).toBeDefined();
        expect(updErr.find(m => m.type === 'Z').status).toBe('E');

        const commitAborted = await sendAndCollect(socket, buildSimpleQuery('COMMIT;'));
        expect(commitAborted.find(m => m.type === 'E')).toBeUndefined();
        expect(commitAborted.find(m => m.type === 'C').tag).toBe('ROLLBACK');
        expect(commitAborted.find(m => m.type === 'Z').status).toBe('I');

        const appName = await sendAndCollect(socket, buildSimpleQuery('SHOW application_name;'));
        expect(appName.find(m => m.type === 'D').values[0]).toBe('stable');

        await sendAndCollect(socket, buildSimpleQuery('DELETE FROM items;'));
    });

    test('#142: Extended Query protocol tracks E state across Bind/Execute/Sync', async () => {
        const { socket } = createConnection();

        expect((await sendAndCollect(socket, buildExtendedQuery('BEGIN'))).find(m => m.type === 'Z').status).toBe('T');

        // Bind error (invalid 2-byte buffer for INT4 OID 23)
        const badBuf = Buffer.alloc(2);
        badBuf.writeInt16BE(5, 0);
        const bindErr = await sendAndCollect(socket, buildExtendedQuery('SELECT $1', [23], [1], [badBuf]));
        expect(bindErr.find(m => m.type === 'E')).toBeDefined();
        expect(bindErr.find(m => m.type === 'Z').status).toBe('E');

        const aborted = await sendAndCollect(socket, buildExtendedQuery('SELECT 1'));
        expect(aborted.find(m => m.type === 'E').errorFields.C).toBe('25P02');
        expect(aborted.find(m => m.type === 'Z').status).toBe('E');

        const commitEnd = await sendAndCollect(socket, buildExtendedQuery('COMMIT'));
        expect(commitEnd.find(m => m.type === 'C').tag).toBe('ROLLBACK');
        expect(commitEnd.find(m => m.type === 'Z').status).toBe('I');
    });

    test('#142: Legacy session without trackFailedTransaction auto-aborts on error and allows subsequent DDL', async () => {
        const parseSql = (await import('../parser/index.js')).default;
        const executeSql = (await import('../execution-engine/index.js')).default;
        const legacySession = { transaction: null, searchPath: ['public'] };
        const runLegacy = async (sql) => {
            const raw = await executeSql(parseSql(sql), legacySession);
            return JSON.parse(raw.endsWith('\0') ? raw.slice(0, -1) : raw);
        };

        await runLegacy('CREATE TABLE legacy_t (id INTEGER PRIMARY KEY, name TEXT NOT NULL);');
        await runLegacy("SET application_name = 'legacy_ok';");
        await runLegacy('BEGIN;');
        await runLegacy("SET application_name = 'legacy_tx';");
        await runLegacy("INSERT INTO legacy_t VALUES (1, 'Alice');");
        await expect(runLegacy("INSERT INTO legacy_t VALUES (1, 'Dup');")).rejects.toThrow(/unique constraint/);

        // Legacy session must be cleared immediately and GUCs restored
        expect(legacySession.transaction).toBeNull();
        expect((await runLegacy('SHOW application_name;')).rows).toEqual([['legacy_ok']]);

        // Subsequent DDL without ROLLBACK must succeed (matching constraints.slt)
        await runLegacy('DROP TABLE legacy_t;');
        await runLegacy('CREATE TABLE legacy_t (id INTEGER PRIMARY KEY, name TEXT NOT NULL);');
        await runLegacy("INSERT INTO legacy_t VALUES (1, 'Seed');");
        await runLegacy('BEGIN;');
        await expect(runLegacy('UPDATE legacy_t SET name = NULL WHERE id = 1;')).rejects.toThrow(/NULL value/);
        expect(legacySession.transaction).toBeNull();
        await runLegacy('DROP TABLE legacy_t;');
    });
});
