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
 * Builds a PgWire frontend message frame.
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
 * Builds an Extended Query Parse + Describe('S') + Bind + Execute + Sync sequence
 * with optional text parameters.
 * @param {string} sql
 * @param {Array<string|null>} [params=[]]
 * @returns {Buffer}
 */
function buildExtendedQuery(sql, params = []) {
    const stmtName = Buffer.from('\0', 'utf8');
    const queryBuf = Buffer.from(sql + '\0', 'utf8');
    const paramOidCount = Buffer.alloc(2);
    paramOidCount.writeInt16BE(0, 0);
    const parseFrame = buildFrame('P', Buffer.concat([stmtName, queryBuf, paramOidCount]));

    const describeFrame = buildFrame('D', Buffer.concat([Buffer.from('S', 'utf8'), stmtName]));

    const portalName = Buffer.from('\0', 'utf8');
    const paramFmtCount = Buffer.alloc(2);
    paramFmtCount.writeInt16BE(0, 0);
    const paramValCount = Buffer.alloc(2);
    paramValCount.writeInt16BE(params.length, 0);
    const paramValBufs = params.map(v => {
        if (v === null || v === undefined) {
            const b = Buffer.alloc(4);
            b.writeInt32BE(-1, 0);
            return b;
        }
        const raw = Buffer.from(String(v), 'utf8');
        const len = Buffer.alloc(4);
        len.writeInt32BE(raw.length, 0);
        return Buffer.concat([len, raw]);
    });
    const resFmtCount = Buffer.alloc(2);
    resFmtCount.writeInt16BE(0, 0);
    const bindFrame = buildFrame('B', Buffer.concat([
        portalName, stmtName, paramFmtCount, paramValCount, ...paramValBufs, resFmtCount
    ]));

    const maxRows = Buffer.alloc(4);
    maxRows.writeInt32BE(0, 0);
    const execFrame = buildFrame('E', Buffer.concat([portalName, maxRows]));
    const syncFrame = buildFrame('S', Buffer.alloc(0));

    return Buffer.concat([parseFrame, describeFrame, bindFrame, execFrame, syncFrame]);
}

/**
 * Parses a buffer of PgWire backend messages into structured objects.
 * @param {Buffer} buf
 * @returns {Array<Object>}
 */
function parseBackendMessages(buf) {
    const messages = [];
    let offset = 0;
    while (offset < buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const len = buf.readUInt32BE(offset + 1);
        const payload = buf.subarray(offset + 5, offset + 1 + len);
        offset += 1 + len;

        if (type === 'T') {
            const count = payload.readInt16BE(0);
            const fields = [];
            let pos = 2;
            for (let i = 0; i < count; i++) {
                const nameEnd = payload.indexOf(0, pos);
                const name = payload.toString('utf8', pos, nameEnd);
                pos = nameEnd + 1;
                const tableOid = payload.readInt32BE(pos);
                const attrNum = payload.readInt16BE(pos + 4);
                const typeOid = payload.readInt32BE(pos + 6);
                pos += 18;
                fields.push({ name, tableOid, attrNum, typeOid });
            }
            messages.push({ type, fields });
        } else if (type === 't') {
            const count = payload.readInt16BE(0);
            const paramOids = [];
            for (let i = 0; i < count; i++) {
                paramOids.push(payload.readInt32BE(2 + i * 4));
            }
            messages.push({ type, paramOids });
        } else if (type === 'D') {
            const count = payload.readInt16BE(0);
            const values = [];
            let pos = 2;
            for (let i = 0; i < count; i++) {
                const colLen = payload.readInt32BE(pos);
                pos += 4;
                if (colLen === -1) {
                    values.push(null);
                } else {
                    values.push(payload.toString('utf8', pos, pos + colLen));
                    pos += colLen;
                }
            }
            messages.push({ type, values });
        } else if (type === 'E') {
            const fields = {};
            let pos = 0;
            while (pos < payload.length && payload[pos] !== 0) {
                const key = String.fromCharCode(payload[pos]);
                const end = payload.indexOf(0, pos + 1);
                fields[key] = payload.toString('utf8', pos + 1, end);
                pos = end + 1;
            }
            messages.push({ type, fields });
        } else if (type === 'Z') {
            messages.push({ type, status: String.fromCharCode(payload[0]) });
        } else {
            messages.push({ type });
        }
    }
    return messages;
}

describe('PgJDBC DatabaseMetaData & current_schema() PgWire Introspection (#203)', () => {
    let tempDir;
    let ProtocolHandler;
    let QueryProxy;
    let shutdown;

    async function openSession() {
        const socket = new MockSocket();
        const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
        const handler = new ProtocolHandler(
            socket,
            (query, cb, options) => QueryProxy.execute(query, session, cb, options),
            session
        );
        socket.emit('data', buildStartupMessage());
        await new Promise(r => setImmediate(r));
        socket.consumeOutput();
        return { socket, session, handler };
    }

    async function sendAndCollect(socket, frame) {
        socket.emit('data', frame);
        const collected = [];
        const deadline = Date.now() + 5000;
        while (Date.now() < deadline) {
            await new Promise(r => setTimeout(r, 5));
            const raw = socket.consumeOutput();
            if (raw.length > 0) {
                const msgs = parseBackendMessages(raw);
                collected.push(...msgs);
                if (msgs.some(m => m.type === 'Z')) {
                    return collected;
                }
            }
        }
        return collected;
    }

    function rowsOf(msgs) {
        return msgs.filter(m => m.type === 'D').map(m => m.values);
    }

    function fieldsOf(msgs) {
        const rowDesc = msgs.find(m => m.type === 'T');
        return rowDesc ? rowDesc.fields : [];
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-pgjdbc-md-'));
        process.env.DATA_DIR = tempDir;

        const execMod = await import('../execution-engine/index.js');
        shutdown = execMod.shutdown;

        const protoMod = await import('../networking/pgwire/ProtocolHandler.js');
        ProtocolHandler = protoMod.ProtocolHandler;

        const proxyMod = await import('../networking/pgwire/QueryProxy.js');
        QueryProxy = proxyMod.QueryProxy;

        const conn = await openSession();
        const ddl = [
            'CREATE SCHEMA billing;',
            "CREATE TABLE items (id INTEGER PRIMARY KEY, code VARCHAR(32) NOT NULL DEFAULT 'init', price NUMERIC(10, 2));",
            'CREATE UNIQUE INDEX idx_items_code ON items (code);',
            'CREATE INDEX idx_items_price ON items (price);',
            'CREATE TABLE billing.invoices (tenant_id INTEGER NOT NULL, inv_id INTEGER NOT NULL, item_id INTEGER REFERENCES public.items(id) ON DELETE CASCADE ON UPDATE RESTRICT, CONSTRAINT pk_invoices PRIMARY KEY (tenant_id, inv_id));',
            'CREATE INDEX idx_inv_composite ON billing.invoices (item_id, inv_id);'
        ];
        for (const sql of ddl) {
            const msgs = await sendAndCollect(conn.socket, buildSimpleQuery(sql));
            expect(msgs.find(m => m.type === 'E')).toBeUndefined();
        }
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    test('Connection.getSchema() / SELECT current_schema() works in Simple and Extended modes', async () => {
        const conn = await openSession();

        const simpleMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('select current_schema()'));
        expect(fieldsOf(simpleMsgs).map(f => f.name)).toEqual(['current_schema']);
        expect(rowsOf(simpleMsgs)).toEqual([['public']]);

        await sendAndCollect(conn.socket, buildSimpleQuery('SET search_path TO billing, public'));
        const extMsgs = await sendAndCollect(conn.socket, buildExtendedQuery('SELECT current_schema()'));
        expect(fieldsOf(extMsgs).map(f => f.name)).toEqual(['current_schema']);
        expect(rowsOf(extMsgs)).toEqual([['billing']]);
    });

    test('DatabaseMetaData.getTables() filters by schema, table pattern, and types in Simple and Extended ($1/$2) modes', async () => {
        const conn = await openSession();

        const getTablesSql = (schemaExpr, tableExpr, typeFilter) =>
            `SELECT NULL AS TABLE_CAT, n.nspname AS TABLE_SCHEM, c.relname AS TABLE_NAME, ` +
            `CASE n.nspname ~ '^pg_' OR n.nspname = 'information_schema' WHEN true THEN 'SYSTEM TABLE' ELSE 'TABLE' END AS TABLE_TYPE, ` +
            `d.description AS REMARKS, '' as TYPE_CAT, '' as TYPE_SCHEM, '' as TYPE_NAME, '' AS SELF_REFERENCING_COL_NAME, '' AS REF_GENERATION ` +
            `FROM pg_catalog.pg_namespace n, pg_catalog.pg_class c ` +
            `LEFT JOIN pg_catalog.pg_description d ON (c.oid = d.objoid AND d.objsubid = 0 and d.classoid = 'pg_class'::regclass) ` +
            `WHERE c.relnamespace = n.oid AND n.nspname LIKE ${schemaExpr} AND c.relname LIKE ${tableExpr} ${typeFilter} ` +
            `ORDER BY TABLE_TYPE,TABLE_SCHEM,TABLE_NAME`;

        const userTableFilter = "AND (false OR ( c.relkind = 'r' AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' ))";
        const simpleMsgs = await sendAndCollect(conn.socket, buildSimpleQuery(getTablesSql("'public'", "'%'", userTableFilter)));
        expect(rowsOf(simpleMsgs)).toEqual([
            [null, 'public', 'items', 'TABLE', null, '', '', '', '', '']
        ]);

        // Extended Query with $1/$2 parameters
        const extMsgs = await sendAndCollect(
            conn.socket,
            buildExtendedQuery(getTablesSql('$1', '$2', userTableFilter), ['billing', 'inv%'])
        );
        const paramDesc = extMsgs.find(m => m.type === 't');
        expect(paramDesc.paramOids).toEqual([25, 25]);
        expect(rowsOf(extMsgs)).toEqual([
            [null, 'billing', 'invoices', 'TABLE', null, '', '', '', '', '']
        ]);

        // System tables query
        const sysTableFilter = "AND (false OR ( c.relkind = 'r' AND (n.nspname = 'pg_catalog' OR n.nspname = 'information_schema') ))";
        const sysMsgs = await sendAndCollect(conn.socket, buildSimpleQuery(getTablesSql("'pg_catalog'", "'pg_settings'", sysTableFilter)));
        expect(rowsOf(sysMsgs)).toEqual([
            [null, 'pg_catalog', 'pg_settings', 'SYSTEM TABLE', null, '', '', '', '', '']
        ]);
    });

    test('DatabaseMetaData.getColumns() returns column OIDs, typmod, attnotnull (t/f), and defaults', async () => {
        const conn = await openSession();

        const getColsSql = (s, t, c) =>
            `SELECT * FROM (SELECT n.nspname,c.relname,a.attname,a.atttypid,` +
            `a.attnotnull OR (t.typtype = 'd' AND t.typnotnull) AS attnotnull,a.atttypmod,a.attlen,t.typtypmod,` +
            `row_number() OVER (PARTITION BY a.attrelid ORDER BY a.attnum) AS attnum, null as attidentity,null as attgenerated,` +
            `pg_catalog.pg_get_expr(def.adbin, def.adrelid) AS adsrc,dsc.description,t.typbasetype,t.typtype ` +
            `FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_class c ON (c.relnamespace = n.oid) ` +
            `JOIN pg_catalog.pg_attribute a ON (a.attrelid=c.oid) JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid) ` +
            `LEFT JOIN pg_catalog.pg_attrdef def ON (a.attrelid=def.adrelid AND a.attnum = def.adnum) ` +
            `LEFT JOIN pg_catalog.pg_description dsc ON (c.oid=dsc.objoid AND a.attnum = dsc.objsubid) ` +
            `WHERE c.relkind in ('r','p','v','f','m') and a.attnum > 0 AND NOT a.attisdropped ` +
            `AND n.nspname LIKE ${s} AND c.relname LIKE ${t}) c WHERE true AND attname LIKE ${c} ORDER BY nspname,c.relname,attnum`;

        const simpleMsgs = await sendAndCollect(conn.socket, buildSimpleQuery(getColsSql("'public'", "'items'", "'%'")));
        expect(rowsOf(simpleMsgs)).toEqual([
            ['public', 'items', 'id', '23', 't', '-1', '4', '-1', '1', null, null, null, null, '0', 'b'],
            ['public', 'items', 'code', '1043', 't', '36', '-1', '-1', '2', null, null, "'init'", null, '0', 'b'],
            ['public', 'items', 'price', '1700', 'f', String(((10 << 16) | 2) + 4), '-1', '-1', '3', null, null, null, null, '0', 'b']
        ]);

        // Extended Query with $1/$2/$3 parameters
        const extMsgs = await sendAndCollect(
            conn.socket,
            buildExtendedQuery(getColsSql('$1', '$2', '$3'), ['public', 'items', 'co%'])
        );
        expect(rowsOf(extMsgs).map(r => r[2])).toEqual(['code']);
    });

    test('DatabaseMetaData.getPrimaryKeys() returns single and composite PKs with ordered KEY_SEQ', async () => {
        const conn = await openSession();

        const getPkSql = (s, t) =>
            `SELECT result.TABLE_CAT, result.TABLE_SCHEM, result.TABLE_NAME, result.COLUMN_NAME, result.KEY_SEQ, result.PK_NAME ` +
            `FROM (SELECT NULL AS TABLE_CAT, n.nspname AS TABLE_SCHEM, ct.relname AS TABLE_NAME, a.attname AS COLUMN_NAME, ` +
            `(information_schema._pg_expandarray(i.indkey)).n AS KEY_SEQ, ci.relname AS PK_NAME, ` +
            `information_schema._pg_expandarray(i.indkey) AS KEYS, a.attnum AS A_ATTNUM ` +
            `FROM pg_catalog.pg_class ct JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid) ` +
            `JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid) JOIN pg_catalog.pg_index i ON (a.attrelid = i.indrelid) ` +
            `JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) WHERE true AND n.nspname = ${s} AND ct.relname = ${t} AND i.indisprimary) result ` +
            `where result.A_ATTNUM = (result.KEYS).x ORDER BY result.table_name, result.pk_name, result.key_seq`;

        const singleMsgs = await sendAndCollect(conn.socket, buildSimpleQuery(getPkSql("'public'", "'items'")));
        expect(rowsOf(singleMsgs)).toEqual([
            [null, 'public', 'items', 'id', '1', 'items_pkey']
        ]);

        const compositeMsgs = await sendAndCollect(
            conn.socket,
            buildExtendedQuery(getPkSql('$1', '$2'), ['billing', 'invoices'])
        );
        expect(rowsOf(compositeMsgs)).toEqual([
            [null, 'billing', 'invoices', 'tenant_id', '1', 'pk_invoices'],
            [null, 'billing', 'invoices', 'inv_id', '2', 'pk_invoices']
        ]);
    });

    test('DatabaseMetaData.getIndexInfo() returns PK and secondary indexes and honors unique=true', async () => {
        const conn = await openSession();

        const getIdxSql = (s, t, uniqueClause = '') =>
            `SELECT tmp.TABLE_CAT, tmp.TABLE_SCHEM, tmp.TABLE_NAME, tmp.NON_UNIQUE, tmp.INDEX_QUALIFIER, tmp.INDEX_NAME, ` +
            `tmp.TYPE, tmp.ORDINAL_POSITION, trim(both '"' from pg_catalog.pg_get_indexdef(tmp.CI_OID, tmp.ORDINAL_POSITION, false)) AS COLUMN_NAME, ` +
            `CASE tmp.AM_CANORDER WHEN true THEN 'A' ELSE NULL END AS ASC_OR_DESC, tmp.CARDINALITY, tmp.PAGES, tmp.FILTER_CONDITION ` +
            `FROM (SELECT NULL AS TABLE_CAT, n.nspname AS TABLE_SCHEM, ct.relname AS TABLE_NAME, NOT i.indisunique AS NON_UNIQUE, ` +
            `NULL AS INDEX_QUALIFIER, ci.relname AS INDEX_NAME, 3 AS TYPE, (information_schema._pg_expandarray(i.indkey)).n AS ORDINAL_POSITION, ` +
            `ci.reltuples AS CARDINALITY, ci.relpages AS PAGES, NULL AS FILTER_CONDITION, ci.oid AS CI_OID, i.indoption AS I_INDOPTION, am.amcanorder AS AM_CANORDER ` +
            `FROM pg_catalog.pg_class ct JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid) JOIN pg_catalog.pg_index i ON (ct.oid = i.indrelid) ` +
            `JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) JOIN pg_catalog.pg_am am ON (ci.relam = am.oid) ` +
            `WHERE true AND n.nspname = ${s} AND ct.relname = ${t} ${uniqueClause}) AS tmp ORDER BY NON_UNIQUE, TYPE, INDEX_NAME, ORDINAL_POSITION`;

        const allMsgs = await sendAndCollect(conn.socket, buildSimpleQuery(getIdxSql("'public'", "'items'")));
        expect(rowsOf(allMsgs).map(r => [r[5], r[8], r[3]])).toEqual([
            ['idx_items_code', 'code', 'f'],
            ['items_pkey', 'id', 'f'],
            ['idx_items_price', 'price', 't']
        ]);

        // unique=true omits non-unique idx_items_price
        const uniqMsgs = await sendAndCollect(
            conn.socket,
            buildExtendedQuery(getIdxSql('$1', '$2', 'AND i.indisunique'), ['public', 'items'])
        );
        expect(rowsOf(uniqMsgs).map(r => [r[5], r[8], r[3]])).toEqual([
            ['idx_items_code', 'code', 'f'],
            ['items_pkey', 'id', 'f']
        ]);
    });

    test('DatabaseMetaData.getImportedKeys, getExportedKeys, and getCrossReference return FK metadata', async () => {
        const conn = await openSession();

        const getFkSql = (whereExtra, orderBy) =>
            `SELECT NULL::text AS PKTABLE_CAT, pkn.nspname AS PKTABLE_SCHEM, pkc.relname AS PKTABLE_NAME, pka.attname AS PKCOLUMN_NAME, ` +
            `NULL::text AS FKTABLE_CAT, fkn.nspname AS FKTABLE_SCHEM, fkc.relname AS FKTABLE_NAME, fka.attname AS FKCOLUMN_NAME, ` +
            `pos.n AS KEY_SEQ, 3 AS UPDATE_RULE, 3 AS DELETE_RULE, con.conname AS FK_NAME, pkic.relname AS PK_NAME, 7 AS DEFERRABILITY ` +
            `FROM pg_catalog.pg_namespace pkn, pg_catalog.pg_class pkc, pg_catalog.pg_attribute pka, ` +
            `pg_catalog.pg_namespace fkn, pg_catalog.pg_class fkc, pg_catalog.pg_attribute fka, ` +
            `pg_catalog.pg_constraint con, pg_catalog.generate_series(1, 32) pos(n), pg_catalog.pg_class pkic ` +
            `WHERE con.contype = 'f' ${whereExtra} ORDER BY ${orderBy}`;

        // getImportedKeys(null, 'billing', 'invoices')
        const imported = await sendAndCollect(
            conn.socket,
            buildSimpleQuery(getFkSql("AND fkn.nspname = 'billing' AND fkc.relname = 'invoices'", 'pkn.nspname,pkc.relname,con.conname,pos.n'))
        );
        expect(rowsOf(imported)).toEqual([
            [null, 'public', 'items', 'id', null, 'billing', 'invoices', 'item_id', '1', '1', '0', 'invoices_item_id_fkey', 'items_pkey', '7']
        ]);

        // getExportedKeys(null, 'public', 'items') via Extended Query
        const exported = await sendAndCollect(
            conn.socket,
            buildExtendedQuery(
                getFkSql('AND pkn.nspname = $1 AND pkc.relname = $2', 'fkn.nspname,fkc.relname,con.conname,pos.n'),
                ['public', 'items']
            )
        );
        expect(rowsOf(exported)).toEqual([
            [null, 'public', 'items', 'id', null, 'billing', 'invoices', 'item_id', '1', '1', '0', 'invoices_item_id_fkey', 'items_pkey', '7']
        ]);

        // getCrossReference(null, 'public', 'items', null, 'billing', 'invoices')
        const xref = await sendAndCollect(
            conn.socket,
            buildExtendedQuery(
                getFkSql('AND pkn.nspname = $1 AND fkn.nspname = $2 AND pkc.relname = $3 AND fkc.relname = $4', 'fkn.nspname,fkc.relname,con.conname,pos.n'),
                ['public', 'billing', 'items', 'invoices']
            )
        );
        expect(rowsOf(xref)).toEqual([
            [null, 'public', 'items', 'id', null, 'billing', 'invoices', 'item_id', '1', '1', '0', 'invoices_item_id_fkey', 'items_pkey', '7']
        ]);
    });

    test('Introspection queries still enforce 25P02 inside an aborted transaction', async () => {
        const conn = await openSession();
        await sendAndCollect(conn.socket, buildSimpleQuery('BEGIN'));
        const err1 = await sendAndCollect(conn.socket, buildSimpleQuery('SELECT * FROM does_not_exist_xyz'));
        expect(err1.find(m => m.type === 'E').fields.C).toBe('42P01');

        const abortedSimple = await sendAndCollect(conn.socket, buildSimpleQuery('SELECT current_schema()'));
        expect(abortedSimple.find(m => m.type === 'E').fields.C).toBe('25P02');

        const abortedExt = await sendAndCollect(conn.socket, buildExtendedQuery('SELECT current_schema()'));
        expect(abortedExt.find(m => m.type === 'E').fields.C).toBe('25P02');

        await sendAndCollect(conn.socket, buildSimpleQuery('ROLLBACK'));
    });
});
