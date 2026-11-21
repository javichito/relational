import fs from 'fs';
import os from 'os';
import path from 'path';
import { EventEmitter } from 'events';
import { Catalog } from '../catalog/Catalog.js';
import parseSql from '../parser/index.js';
import executeSql, { describeSql, shutdown } from '../execution-engine/index.js';
import { ProtocolHandler } from '../networking/pgwire/ProtocolHandler.js';
import { QueryProxy } from '../networking/pgwire/QueryProxy.js';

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

function buildStartupMessage(params) {
    const parts = [Buffer.alloc(4)];
    parts[0].writeInt32BE(196608, 0); // Protocol 3.0
    for (const [k, v] of Object.entries(params)) {
        parts.push(Buffer.from(`${k}\0${v}\0`, 'utf8'));
    }
    parts.push(Buffer.from('\0', 'utf8'));
    const body = Buffer.concat(parts);
    const frame = Buffer.alloc(4 + body.length);
    frame.writeInt32BE(frame.length, 0);
    body.copy(frame, 4);
    return frame;
}

function buildFrontendMessage(typeChar, payloadBuf) {
    const frame = Buffer.alloc(5 + payloadBuf.length);
    frame[0] = typeChar.charCodeAt(0);
    frame.writeInt32BE(4 + payloadBuf.length, 1);
    payloadBuf.copy(frame, 5);
    return frame;
}

function buildParse(stmtName, sql, paramOids = []) {
    const head = Buffer.from(`${stmtName}\0${sql}\0`, 'utf8');
    const oidsBuf = Buffer.alloc(2 + paramOids.length * 4);
    oidsBuf.writeInt16BE(paramOids.length, 0);
    paramOids.forEach((oid, i) => oidsBuf.writeUInt32BE(oid, 2 + i * 4));
    return buildFrontendMessage('P', Buffer.concat([head, oidsBuf]));
}

function buildDescribe(kind, name) {
    return buildFrontendMessage('D', Buffer.from(`${kind}${name}\0`, 'utf8'));
}

function buildBind(portalName, stmtName, params = []) {
    const head = Buffer.from(`${portalName}\0${stmtName}\0`, 'utf8');
    const paramFormats = Buffer.alloc(2);
    paramFormats.writeInt16BE(0, 0);
    const paramCount = Buffer.alloc(2);
    paramCount.writeInt16BE(params.length, 0);
    const paramBufs = params.map(val => {
        if (val === null) {
            const len = Buffer.alloc(4);
            len.writeInt32BE(-1, 0);
            return len;
        }
        const bytes = Buffer.from(String(val), 'utf8');
        const len = Buffer.alloc(4);
        len.writeInt32BE(bytes.length, 0);
        return Buffer.concat([len, bytes]);
    });
    const resFormats = Buffer.alloc(2);
    resFormats.writeInt16BE(0, 0);
    return buildFrontendMessage('B', Buffer.concat([head, paramFormats, paramCount, ...paramBufs, resFormats]));
}

function buildExecute(portalName, maxRows = 0) {
    const nameBuf = Buffer.from(`${portalName}\0`, 'utf8');
    const maxBuf = Buffer.alloc(4);
    maxBuf.writeInt32BE(maxRows, 0);
    return buildFrontendMessage('E', Buffer.concat([nameBuf, maxBuf]));
}

function buildSync() {
    return buildFrontendMessage('S', Buffer.alloc(0));
}

function parseBackendMessages(buf) {
    const msgs = [];
    let offset = 0;

    while (offset < buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readUInt32BE(offset + 1);
        const payload = buf.subarray(offset + 5, offset + 1 + length);
        offset += 1 + length;

        const msg = { type, payload };
        if (type === 'C') {
            msg.tag = payload.toString('utf8', 0, payload.length - 1);
        } else if (type === 'Z') {
            msg.txStatus = String.fromCharCode(payload[0]);
        } else if (type === 't') {
            const count = payload.readInt16BE(0);
            msg.paramOids = [];
            for (let i = 0; i < count; i++) {
                msg.paramOids.push(payload.readUInt32BE(2 + i * 4));
            }
        } else if (type === 'T') {
            const count = payload.readInt16BE(0);
            msg.fields = [];
            let p = 2;
            for (let i = 0; i < count; i++) {
                const nameEnd = payload.indexOf(0, p);
                const name = payload.toString('utf8', p, nameEnd);
                p = nameEnd + 1;
                const tableOid = payload.readUInt32BE(p);
                const columnAttrNum = payload.readInt16BE(p + 4);
                const typeOid = payload.readUInt32BE(p + 6);
                p += 18;
                msg.fields.push({ name, tableOid, columnAttrNum, typeOid });
            }
        } else if (type === 'D') {
            const count = payload.readInt16BE(0);
            msg.values = [];
            let p = 2;
            for (let i = 0; i < count; i++) {
                const len = payload.readInt32BE(p);
                p += 4;
                if (len === -1) {
                    msg.values.push(null);
                } else {
                    msg.values.push(payload.toString('utf8', p, p + len));
                    p += len;
                }
            }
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
        }
        msgs.push(msg);
    }
    return msgs;
}

function waitForReadyForQuery(socket) {
    return new Promise((resolve) => {
        const check = () => {
            const combined = Buffer.concat(socket.chunks);
            const msgs = parseBackendMessages(combined);
            if (msgs.some(m => m.type === 'Z')) {
                socket.off('written', check);
                resolve(parseBackendMessages(socket.drain()));
            }
        };
        socket.on('written', check);
        check();
    });
}

describe('SERIAL MANIFEST persistence & compaction', () => {
    let tmpDir;

    beforeEach(() => {
        tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'rel-serial-manifest-'));
    });

    afterEach(() => {
        fs.rmSync(tmpDir, { recursive: true, force: true });
    });

    test('persists nextval and setval across Catalog reopen and compactManifest without reusing IDs', async () => {
        const cat1 = new Catalog(tmpDir);
        await cat1.open();
        await cat1.createTable('public', 'orders', [
            { name: 'id', dataType: 'INTEGER', isSerial: true, primaryKey: true, notNull: true },
            { name: 'big_id', dataType: 'BIGINT', isSerial: true, notNull: true },
            { name: 'label', dataType: 'TEXT' }
        ]);

        expect((await cat1.nextval('public.orders_id_seq')).value).toBe(1n);
        expect((await cat1.nextval('public.orders_id_seq')).value).toBe(2n);
        expect((await cat1.setval('public.orders_big_id_seq', 5000000000n, false)).value).toBe(5000000000n);
        await cat1.close();

        // Reopen from MANIFEST: must continue from 3 and 5000000000
        const cat2 = new Catalog(tmpDir);
        await cat2.open();
        expect((await cat2.nextval('public.orders_id_seq')).value).toBe(3n);
        expect((await cat2.nextval('public.orders_big_id_seq')).value).toBe(5000000000n);
        expect((await cat2.nextval('public.orders_big_id_seq')).value).toBe(5000000001n);

        // Compact MANIFEST and reopen again
        await cat2.compactManifest();
        await cat2.close();

        const cat3 = new Catalog(tmpDir);
        await cat3.open();
        expect((await cat3.nextval('public.orders_id_seq')).value).toBe(4n);
        expect((await cat3.nextval('public.orders_big_id_seq')).value).toBe(5000000002n);

        // Drop table cleans up sequences across reopen
        await cat3.dropTable('orders', false, 'public');
        await cat3.close();

        const cat4 = new Catalog(tmpDir);
        await cat4.open();
        expect(cat4.getSequence('public.orders_id_seq')).toBeNull();
        expect(cat4.getSequence('public.orders_big_id_seq')).toBeNull();
        await cat4.close();
    });
});

describe('INSERT ... RETURNING Extended Query, session currval, and PG_SLEEP', () => {
    afterAll(async () => {
        const s = { searchPath: ['public'], currentDatabase: 'relational' };
        await executeSql(parseSql('DROP TABLE IF EXISTS widgets'), s);
        await executeSql(parseSql('DROP TABLE IF EXISTS sess_seq'), s);
        await shutdown();
    });

    test('describeSql and PgWire Extended Query return RowDescription and DataRow for INSERT ... RETURNING', async () => {
        const execSession = { searchPath: ['public'], currentDatabase: 'relational', user: 'alice' };
        await executeSql(parseSql('CREATE TABLE widgets (id SERIAL PRIMARY KEY, name TEXT NOT NULL)'), execSession);

        // Verify describeSql metadata directly
        const desc = describeSql(
            parseSql('INSERT INTO widgets (name) VALUES ($1) RETURNING id, name'),
            execSession
        );
        expect(desc.inferredParamTypes).toEqual(['TEXT']);
        expect(desc.resultColumns).toHaveLength(2);
        expect(desc.resultColumns[0].name).toBe('id');
        expect(desc.resultColumns[0].dataType).toBe('INTEGER');
        expect(desc.resultColumns[1].name).toBe('name');
        expect(desc.resultColumns[1].dataType).toBe('TEXT');

        // Drive full PgWire Extended Query handshake + Parse/Describe/Bind/Execute/Sync (pgjdbc getGeneratedKeys flow)
        const socket = new MockSocket();
        const wireSession = { searchPath: ['public'], currentDatabase: 'relational' };
        const handler = new ProtocolHandler(
            socket,
            (query, callback, options) => QueryProxy.execute(query, wireSession, callback, options),
            wireSession
        );

        const startupDone = waitForReadyForQuery(socket);
        handler.handleData(buildStartupMessage({ user: 'alice', database: 'relational' }));
        await startupDone;

        const extDone = waitForReadyForQuery(socket);
        handler.handleData(Buffer.concat([
            buildParse('ins_stmt', 'INSERT INTO widgets (name) VALUES ($1) RETURNING id, name', []),
            buildDescribe('S', 'ins_stmt'),
            buildBind('', 'ins_stmt', ['sprocket']),
            buildExecute('', 0),
            buildSync()
        ]));
        const msgs = await extDone;

        const paramDesc = msgs.find(m => m.type === 't');
        const rowDesc = msgs.find(m => m.type === 'T');
        const dataRow = msgs.find(m => m.type === 'D');
        const cmdComplete = msgs.find(m => m.type === 'C');

        expect(paramDesc).toBeDefined();
        expect(paramDesc.paramOids).toEqual([25]); // TEXT OID
        expect(rowDesc).toBeDefined();
        expect(rowDesc.fields.map(f => ({ name: f.name, typeOid: f.typeOid }))).toEqual([
            { name: 'id', typeOid: 23 },   // INT4 OID
            { name: 'name', typeOid: 25 }  // TEXT OID
        ]);
        expect(dataRow).toBeDefined();
        expect(dataRow.values).toEqual(['1', 'sprocket']);
        expect(cmdComplete.tag).toBe('INSERT 0 1');

        // Verify CURRENT_USER reflects the PgWire startup user
        const userRes = JSON.parse((await executeSql(parseSql('SELECT CURRENT_USER, SESSION_USER'), wireSession)).replace(/\0$/, ''));
        expect(userRes.rows).toEqual([['alice', 'alice']]);
    });

    test('currval is isolated per session', async () => {
        const s1 = { searchPath: ['public'], currentDatabase: 'relational' };
        const s2 = { searchPath: ['public'], currentDatabase: 'relational' };

        await executeSql(parseSql('CREATE TABLE sess_seq (id SERIAL PRIMARY KEY, v TEXT)'), s1);
        await executeSql(parseSql("INSERT INTO sess_seq (v) VALUES ('one')"), s1);

        const res1 = JSON.parse((await executeSql(parseSql("SELECT currval('public.sess_seq_id_seq')"), s1)).replace(/\0$/, ''));
        expect(res1.rows).toEqual([['1']]);

        // Session 2 has never called nextval on this sequence
        await expect(
            executeSql(parseSql("SELECT currval('public.sess_seq_id_seq')"), s2)
        ).rejects.toThrow(/not yet defined in this session/);
    });

    test('PG_SLEEP pauses execution for at least the requested duration', async () => {
        const session = { searchPath: ['public'], currentDatabase: 'relational' };
        const start = Date.now();
        const raw = await executeSql(parseSql('SELECT PG_SLEEP(0.05)'), session);
        const elapsed = Date.now() - start;
        const parsed = JSON.parse(raw.replace(/\0$/, ''));
        expect(parsed.rows).toEqual([[null]]);
        expect(elapsed).toBeGreaterThanOrEqual(40);
    });
});
