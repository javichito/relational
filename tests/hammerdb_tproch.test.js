import fs from 'fs';
import os from 'os';
import path from 'path';
import { EventEmitter } from 'events';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { buildRowKey, buildRowScanRange } from '../storage/lsm/keyUtils.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../storage/lsm/mvccUtils.js';
import { encodeCompositePrimaryKey, toStorageRow } from '../execution-engine/ValueUtils.js';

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
 * Builds a PgWire StartupMessage (protocol 3.0).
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
 * Builds a PgWire frontend frame.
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
 * Builds an Extended Query Parse/Bind/Describe(P)/Execute/Sync pipeline.
 * @param {string} sql
 * @returns {Buffer}
 */
function buildExtendedQuery(sql) {
    const parsePayload = Buffer.concat([
        Buffer.from('\0', 'utf8'),
        Buffer.from(sql + '\0', 'utf8'),
        Buffer.alloc(2) // 0 param OIDs
    ]);
    const bindPayload = Buffer.concat([
        Buffer.from('\0\0', 'utf8'),
        Buffer.alloc(6) // 0 format codes, 0 params, 0 result format codes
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
 * Reads a null-terminated UTF-8 string from a PgWire payload buffer.
 * @param {Buffer} payload
 * @param {number} startOffset
 * @returns {{ value: string, nextOffset: number }}
 */
function readCString(payload, startOffset) {
    const nullPos = payload.indexOf(0, startOffset);
    if (nullPos === -1) {
        return { value: payload.toString('utf8', startOffset), nextOffset: payload.length };
    }
    return { value: payload.toString('utf8', startOffset, nullPos), nextOffset: nullPos + 1 };
}

/**
 * Parses PgWire backend key-value field lists shared by ErrorResponse ('E') and NoticeResponse ('N').
 * @param {Buffer} payload
 * @returns {Object<string, string>}
 */
function parseNoticeOrErrorFields(payload) {
    const fields = {};
    let pos = 0;
    while (pos < payload.length) {
        const fieldType = String.fromCharCode(payload[pos]);
        if (fieldType === '\0') break;
        pos++;
        const { value, nextOffset } = readCString(payload, pos);
        fields[fieldType] = value;
        pos = nextOffset;
    }
    return fields;
}

/**
 * Parses backend PgWire messages including RowDescription ('T'), DataRow ('D'),
 * NoticeResponse ('N'), CommandComplete ('C'), ErrorResponse ('E'), and ReadyForQuery ('Z').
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

        if (type === 'T') {
            const count = payload.readInt16BE(0);
            let p = 2;
            const fields = [];
            for (let i = 0; i < count; i++) {
                const nameRes = readCString(payload, p);
                p = nameRes.nextOffset;
                const tableOid = payload.readUInt32BE(p);
                const attrNum = payload.readInt16BE(p + 4);
                const typeOid = payload.readUInt32BE(p + 6);
                const typeSize = payload.readInt16BE(p + 10);
                const typeMod = payload.readInt32BE(p + 12);
                const formatCode = payload.readInt16BE(p + 16);
                p += 18;
                fields.push({ name: nameRes.value, tableOid, attrNum, typeOid, typeSize, typeMod, formatCode });
            }
            messages.push({ type, fields });
        } else if (type === 'D') {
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
        } else if (type === 'E' || type === 'N') {
            messages.push({ type, fields: parseNoticeOrErrorFields(payload) });
        } else {
            messages.push({ type });
        }
        offset = end;
    }
    return messages;
}

describe('HammerDB TPROC-H Durability, Crash Recovery, and PgWire Protocol (#214)', () => {
    const tempDirs = [];

    /**
     * Allocates a temporary cluster data directory cleaned up in afterAll.
     * @param {string} prefix
     * @returns {string}
     */
    function createTempDir(prefix) {
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
        tempDirs.push(dir);
        return dir;
    }

    afterAll(() => {
        for (const dir of tempDirs) {
            if (fs.existsSync(dir)) {
                fs.rmSync(dir, { recursive: true, force: true });
            }
        }
    });

    test('ALTER TABLE ADD PRIMARY KEY recovers idempotently after mid-migration crash and preserves secondary indexes', async () => {
        const crashDir = createTempDir('relational-hdb-crash-');
        const dm1 = new DatabaseManager(crashDir);
        await dm1.open();

        try {
            const ctx1 = dm1.getDatabase(DEFAULT_DATABASE);
            await ctx1.catalog.createTable('region', [
                { name: 'r_regionkey', dataType: 'NUMERIC' },
                { name: 'r_name', dataType: 'CHAR', maxLength: 25 }
            ]);
            const table = ctx1.catalog.getTable('region');

            const idxDef = await ctx1.catalog.createIndex({
                name: 'idx_region_name',
                tableName: 'region',
                columns: ['r_name'],
                unique: false
            });
            await ctx1.indexManager.createIndex(idxDef, table, ctx1.lsm);
            ctx1.unifiedWal.register(`idx:public.${idxDef.name}`, ctx1.indexManager.getIndex('idx_region_name', 'public').lsm);

            const initialRows = [
                { uuid: '11111111-1111-1111-1111-111111111111', row: ['0', 'AFRICA'.padEnd(25, ' ')] },
                { uuid: '22222222-2222-2222-2222-222222222222', row: ['1', 'AMERICA'.padEnd(25, ' ')] },
                { uuid: '33333333-3333-3333-3333-333333333333', row: ['2', 'ASIA'.padEnd(25, ' ')] }
            ];

            const initTs = await ctx1.txManager.allocateCommitTs();
            const initPrimary = initialRows.map(item => ({
                type: 'put',
                key: encodeVersionedKey(buildRowKey('region', item.uuid, 'public'), initTs),
                value: toStorageRow(item.row)
            }));
            const secIdx = ctx1.indexManager.getIndex('idx_region_name', 'public');
            const initIdx = initialRows.map(item =>
                secIdx.buildInsertEntry(item.row, item.uuid, table, initTs)
            );
            await ctx1.unifiedWal.multiLSMBatch(new Map([
                ['primary', initPrimary],
                ['idx:public.idx_region_name', initIdx]
            ]));
            ctx1.txManager.publishCommitTs(initTs);

            // Simulate crash mid-ALTER_PK: persist BEGIN_ALTER_PK marker in MANIFEST,
            // migrate only row 0, and leave rows 1 and 2 on UUID keys without updating constraints.
            await ctx1.catalog.markAlterPkPending('public', 'region', ['r_regionkey'], 'region_pk');
            const partialTs = await ctx1.txManager.allocateCommitTs();
            const pkEncoded0 = encodeCompositePrimaryKey([initialRows[0].row[0]], [table.columns[0]]);
            const partialPrimary = [
                {
                    type: 'put',
                    key: encodeVersionedKey(buildRowKey('region', initialRows[0].uuid, 'public'), partialTs),
                    value: MVCC_TOMBSTONE
                },
                {
                    type: 'put',
                    key: encodeVersionedKey(buildRowKey('region', pkEncoded0, 'public'), partialTs),
                    value: toStorageRow(initialRows[0].row)
                }
            ];
            const partialIdx = secIdx.buildUpdateEntries(
                initialRows[0].row,
                initialRows[0].row,
                initialRows[0].uuid,
                pkEncoded0,
                table,
                partialTs
            );
            await ctx1.unifiedWal.multiLSMBatch(new Map([
                ['primary', partialPrimary],
                ['idx:public.idx_region_name', partialIdx]
            ]));
            ctx1.txManager.publishCommitTs(partialTs);
        } finally {
            await dm1.closeAll();
        }

        // Restart DatabaseManager: crash recovery must finish migrating remaining UUID rows and clear BEGIN_ALTER_PK
        const dm2 = new DatabaseManager(crashDir);
        await dm2.open();
        try {
            const ctx2 = dm2.getDatabase(DEFAULT_DATABASE);
            const recoveredTable = ctx2.catalog.getTable('region');
            expect(recoveredTable.getPrimaryKeyColumns()).toEqual(['r_regionkey']);
            expect(recoveredTable.primaryKeyConstraintName).toBe('region_pk');
            expect(ctx2.catalog.pendingOps.has('alter_pk:public.region')).toBe(false);

            const { startKey, endKey } = buildRowScanRange('region', 'public');
            const liveKeys = [];
            for await (const entry of ctx2.lsm.scanVersioned(startKey, endKey, Infinity)) {
                liveKeys.push(entry.key);
            }
            expect(liveKeys).toHaveLength(3);
            for (const item of [
                { keyVal: '0', name: 'AFRICA'.padEnd(25, ' ') },
                { keyVal: '1', name: 'AMERICA'.padEnd(25, ' ') },
                { keyVal: '2', name: 'ASIA'.padEnd(25, ' ') }
            ]) {
                const expectedPk = encodeCompositePrimaryKey([item.keyVal], [recoveredTable.columns[0]]);
                expect(liveKeys).toContain(buildRowKey('region', expectedPk, 'public'));

                const idx = ctx2.indexManager.getIndex('idx_region_name', 'public');
                const idxPks = [];
                for await (const entry of idx.scanVersioned([item.name], [item.name], [recoveredTable.columns[1]], { readTs: Infinity })) {
                    idxPks.push(idx.extractPKFromKey(entry.key));
                }
                expect(idxPks).toEqual([expectedPk]);
            }
        } finally {
            await dm2.closeAll();
        }
    });

    test('Roles, MD5 password hashes, and database owner/tablespace persist across DatabaseManager restart', async () => {
        const clusterDir = createTempDir('relational-hdb-roles-');
        const dm1 = new DatabaseManager(clusterDir);
        await dm1.open();

        let createdRoleOid;
        try {
            await dm1.createRole('tpch_user', {
                password: 'tpch_secret',
                isSuperuser: false,
                canCreateDb: true,
                canLogin: true
            });
            await dm1.createRole('hdb_owner', {
                isSuperuser: true,
                canCreateDb: true,
                canCreateRole: true,
                canLogin: true
            });
            await dm1.grantRoles(['hdb_owner'], ['tpch_user']);
            await dm1.createDatabase('tpch_db', false, { owner: 'tpch_user', tablespace: 'pg_default' });
            await dm1.alterDatabase('tpch_db', { owner: 'hdb_owner', tablespace: 'pg_default' });
            createdRoleOid = dm1.getRole('hdb_owner').oid;
        } finally {
            await dm1.closeAll();
        }

        const dm2 = new DatabaseManager(clusterDir);
        await dm2.open();
        try {
            const tpchRole = dm2.getRole('tpch_user');
            const ownerRole = dm2.getRole('hdb_owner');
            expect(tpchRole).not.toBeNull();
            expect(tpchRole.canCreateDb).toBe(true);
            expect(tpchRole.passwordHash).toMatch(/^SCRAM-SHA-256\$\d+:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+$/);
            expect(tpchRole.memberOf).toContain('hdb_owner');

            expect(ownerRole.oid).toBe(createdRoleOid);
            const dbMeta = dm2.getDatabaseMeta('tpch_db');
            expect(dbMeta.owner).toBe('hdb_owner');
            expect(dm2.getRole(dbMeta.owner).oid).toBe(createdRoleOid);
            expect(dbMeta.tablespace).toBe('pg_default');
        } finally {
            await dm2.closeAll();
        }
    });

    describe('PgWire v3 Notices, Command Tags, Column Names, and Deferred FK Atomicity', () => {
        let engineTempDir;
        let ProtocolHandler;
        let QueryProxy;
        let shutdown;

        /**
         * Creates an authenticated ProtocolHandler with MockSocket.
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
         * Sends a PgWire buffer and collects backend messages until ReadyForQuery ('Z').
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
            engineTempDir = createTempDir('relational-hdb-pgwire-');
            process.env.DATA_DIR = engineTempDir;

            ({ ProtocolHandler } = await import('../networking/pgwire/ProtocolHandler.js'));
            ({ QueryProxy } = await import('../networking/pgwire/QueryProxy.js'));
            ({ shutdown } = await import('../execution-engine/index.js'));
        });

        afterAll(async () => {
            if (shutdown) {
                await shutdown();
            }
        });

        test('NoticeResponse on COMMIT/ROLLBACK outside tx respects client_min_messages, and CommandComplete tags match PostgreSQL', async () => {
            const { socket } = createConnection();

            // Default client_min_messages ('notice') emits single WARNING NoticeResponse before CommandComplete
            const commitSimple = await sendAndCollect(socket, buildSimpleQuery('COMMIT;'));
            const commitNotices = commitSimple.filter(m => m.type === 'N');
            expect(commitNotices).toHaveLength(1);
            expect(commitNotices[0].fields).toMatchObject({
                S: 'WARNING',
                C: '25P01',
                M: 'there is no transaction in progress'
            });
            expect(commitSimple.find(m => m.type === 'C').tag).toBe('COMMIT');
            expect(commitSimple.find(m => m.type === 'Z').status).toBe('I');

            const rollbackExtended = await sendAndCollect(socket, buildExtendedQuery('ROLLBACK'));
            const rbNotices = rollbackExtended.filter(m => m.type === 'N');
            expect(rbNotices).toHaveLength(1);
            expect(rbNotices[0].fields.C).toBe('25P01');
            expect(rollbackExtended.find(m => m.type === 'C').tag).toBe('ROLLBACK');

            // Threshold 'warning' still emits WARNING notice
            await sendAndCollect(socket, buildSimpleQuery("SET client_min_messages = 'warning';"));
            const warnCommit = await sendAndCollect(socket, buildSimpleQuery('COMMIT;'));
            expect(warnCommit.filter(m => m.type === 'N')).toHaveLength(1);

            // Threshold 'error' suppresses WARNING notice while preserving COMMIT completion
            await sendAndCollect(socket, buildSimpleQuery("SET client_min_messages = 'error';"));
            const suppressedRollback = await sendAndCollect(socket, buildSimpleQuery('ROLLBACK;'));
            expect(suppressedRollback.filter(m => m.type === 'N')).toHaveLength(0);
            expect(suppressedRollback.find(m => m.type === 'C').tag).toBe('ROLLBACK');

            // Verify DDL & SET CONSTRAINTS command tags
            expect((await sendAndCollect(socket, buildSimpleQuery("CREATE ROLE wire_role LOGIN PASSWORD 'pw';"))).find(m => m.type === 'C').tag).toBe('CREATE ROLE');
            expect((await sendAndCollect(socket, buildSimpleQuery('ALTER ROLE wire_role SUPERUSER;'))).find(m => m.type === 'C').tag).toBe('ALTER ROLE');
            expect((await sendAndCollect(socket, buildSimpleQuery('CREATE TABLE wire_t (id NUMERIC);'))).find(m => m.type === 'C').tag).toBe('CREATE TABLE');
            expect((await sendAndCollect(socket, buildSimpleQuery('ALTER TABLE wire_t ADD CONSTRAINT wire_t_pk PRIMARY KEY (id);'))).find(m => m.type === 'C').tag).toBe('ALTER TABLE');
            await sendAndCollect(socket, buildSimpleQuery('BEGIN;'));
            expect((await sendAndCollect(socket, buildSimpleQuery('SET CONSTRAINTS ALL DEFERRED;'))).find(m => m.type === 'C').tag).toBe('SET CONSTRAINTS');
            await sendAndCollect(socket, buildSimpleQuery('ROLLBACK;'));
            expect((await sendAndCollect(socket, buildSimpleQuery('DROP ROLE wire_role;'))).find(m => m.type === 'C').tag).toBe('DROP ROLE');
        });

        test("RowDescription uses 'exists' and 'current_setting' on both Simple and Extended Query Describe paths", async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('CREATE TABLE hdb_probe (id INTEGER PRIMARY KEY);'));

            const existsSql = "SELECT EXISTS (SELECT FROM pg_tables WHERE schemaname = 'public' AND tablename = 'hdb_probe')";
            const existsSimple = await sendAndCollect(socket, buildSimpleQuery(existsSql));
            expect(existsSimple.find(m => m.type === 'T').fields[0].name).toBe('exists');
            expect(existsSimple.find(m => m.type === 'D').values).toEqual(['true']);

            const existsExt = await sendAndCollect(socket, buildExtendedQuery(existsSql));
            expect(existsExt.find(m => m.type === 'T').fields[0].name).toBe('exists');
            expect(existsExt.find(m => m.type === 'D').values).toEqual(['true']);

            const settingSql = "SELECT current_setting('server_version')";
            const settingSimple = await sendAndCollect(socket, buildSimpleQuery(settingSql));
            expect(settingSimple.find(m => m.type === 'T').fields[0].name).toBe('current_setting');

            const settingExt = await sendAndCollect(socket, buildExtendedQuery(settingSql));
            expect(settingExt.find(m => m.type === 'T').fields[0].name).toBe('current_setting');
        });

        test('Deferred FK commit-time failure aborts transaction atomically with zero partial primary or secondary index writes', async () => {
            const { socket } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('CREATE TABLE def_orders (o_orderkey NUMERIC PRIMARY KEY, o_tag TEXT);'));
            await sendAndCollect(socket, buildSimpleQuery('CREATE INDEX idx_def_orders_tag ON def_orders (o_tag);'));
            await sendAndCollect(socket, buildSimpleQuery(
                'CREATE TABLE def_lineitem (l_linenumber NUMERIC, l_orderkey NUMERIC, l_flag CHAR(1), PRIMARY KEY (l_linenumber, l_orderkey), CONSTRAINT lineitem_order_fk FOREIGN KEY (l_orderkey) REFERENCES def_orders (o_orderkey) DEFERRABLE INITIALLY IMMEDIATE);'
            ));
            await sendAndCollect(socket, buildSimpleQuery('CREATE INDEX idx_def_li_flag ON def_lineitem (l_flag);'));

            await sendAndCollect(socket, buildSimpleQuery('BEGIN;'));
            await sendAndCollect(socket, buildSimpleQuery('SET CONSTRAINTS lineitem_order_fk DEFERRED;'));
            await sendAndCollect(socket, buildSimpleQuery("INSERT INTO def_orders VALUES (1, 'orphan_tx');"));
            await sendAndCollect(socket, buildSimpleQuery("INSERT INTO def_lineitem VALUES (1, 9999, 'X');"));

            const commitMsgs = await sendAndCollect(socket, buildSimpleQuery('COMMIT;'));
            const errMsg = commitMsgs.find(m => m.type === 'E');
            expect(errMsg).toBeDefined();
            expect(errMsg.fields.C).toBe('23503');
            expect(commitMsgs.find(m => m.type === 'Z').status).toBe('I');

            // Neither primary table nor secondary index retained uncommitted rows
            const checkOrderIdx = await sendAndCollect(socket, buildSimpleQuery("SELECT o_orderkey FROM def_orders WHERE o_tag = 'orphan_tx';"));
            expect(checkOrderIdx.filter(m => m.type === 'D')).toHaveLength(0);

            const checkLineIdx = await sendAndCollect(socket, buildSimpleQuery("SELECT l_orderkey FROM def_lineitem WHERE l_flag = 'X';"));
            expect(checkLineIdx.filter(m => m.type === 'D')).toHaveLength(0);
        });
    });
});
