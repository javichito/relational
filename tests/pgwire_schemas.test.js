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
    header.writeUInt32BE(196608, 4); // 3.0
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
 * @returns {Buffer}
 */
function buildExtendedQuery(sql) {
    const parsePayload = Buffer.concat([
        Buffer.from('\0', 'utf8'),
        Buffer.from(sql + '\0', 'utf8'),
        Buffer.from([0, 0])
    ]);
    const bindPayload = Buffer.concat([
        Buffer.from('\0\0', 'utf8'),
        Buffer.from([0, 0, 0, 0, 0, 0])
    ]);
    const execHeader = Buffer.alloc(5);
    execHeader.writeUInt8(0, 0); // empty portal name \0
    execHeader.writeInt32BE(0, 1); // maxRows = 0
    return Buffer.concat([
        buildFrame('P', parsePayload),
        buildFrame('B', bindPayload),
        buildFrame('D', Buffer.from('P\0', 'utf8')),
        buildFrame('E', execHeader),
        buildFrame('S', Buffer.alloc(0))
    ]);
}

/**
 * Parses backend PgWire messages from a Buffer.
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
            const numFields = payload.readInt16BE(0);
            let p = 2;
            const fields = [];
            for (let i = 0; i < numFields; i++) {
                const nullIdx = payload.indexOf(0, p);
                const name = payload.toString('utf8', p, nullIdx);
                p = nullIdx + 1;
                const tableOid = payload.readUInt32BE(p);
                const columnAttrNum = payload.readInt16BE(p + 4);
                const typeOid = payload.readUInt32BE(p + 6);
                const typeLen = payload.readInt16BE(p + 10);
                const typeMod = payload.readInt32BE(p + 12);
                const formatCode = payload.readInt16BE(p + 16);
                p += 18;
                fields.push({ name, tableOid, columnAttrNum, typeOid, typeLen, typeMod, formatCode });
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
        } else if (type === 'E') {
            messages.push({ type, raw: payload.toString('utf8') });
        } else {
            messages.push({ type });
        }
        offset = end;
    }
    return messages;
}

describe('Phase 6: PgWire Protocol Schema Integration (In-Process)', () => {
    let tempDir;
    let ProtocolHandler;
    let QueryProxy;
    let MessageBuilder;
    let shutdown;

    /**
     * Creates an authenticated ProtocolHandler with a MockSocket and runs Startup.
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
        socket.consumeOutput(); // Drain startup messages
        return { socket, session, handler };
    }

    /**
     * Sends a Simple Query or Extended Query buffer and waits for ReadyForQuery ('Z').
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
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-phase6-'));
        process.env.DATA_DIR = tempDir;

        ({ ProtocolHandler } = await import('../networking/pgwire/ProtocolHandler.js'));
        ({ QueryProxy } = await import('../networking/pgwire/QueryProxy.js'));
        ({ MessageBuilder } = await import('../networking/pgwire/MessageBuilder.js'));
        ({ MessageBuilder } = await import('../networking/pgwire/MessageBuilder.js'));
        ({ shutdown } = await import('../execution-engine/index.js'));

        // Seed schemas and tables for tests
        const conn = createConnection();
        await sendAndCollect(conn.socket, buildSimpleQuery('CREATE SCHEMA analytics;'));
        await sendAndCollect(conn.socket, buildSimpleQuery('CREATE SCHEMA billing;'));
        await sendAndCollect(conn.socket, buildSimpleQuery(
            'CREATE TABLE public.users (id INTEGER PRIMARY KEY, name TEXT NOT NULL);'
        ));
        await sendAndCollect(conn.socket, buildSimpleQuery(
            'CREATE TABLE analytics.events (id INTEGER PRIMARY KEY, kind TEXT, score INTEGER);'
        ));
        await sendAndCollect(conn.socket, buildSimpleQuery(
            'CREATE TABLE billing.invoices (id INTEGER PRIMARY KEY, amount INTEGER);'
        ));
        await sendAndCollect(conn.socket, buildSimpleQuery(
            'CREATE TABLE billing.users (id INTEGER PRIMARY KEY, email TEXT);'
        ));
        await sendAndCollect(conn.socket, buildSimpleQuery(
            "INSERT INTO public.users VALUES (1, 'public-alice');"
        ));
        await sendAndCollect(conn.socket, buildSimpleQuery(
            "INSERT INTO billing.users VALUES (1, 'billing@example.com');"
        ));
        await sendAndCollect(conn.socket, buildSimpleQuery(
            "INSERT INTO analytics.events VALUES (10, 'click', 42);"
        ));
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    describe('6.1 Session Search Path', () => {
        test('Initializes session.searchPath to ["public"] and isolates per connection', async () => {
            const connA = createConnection();
            const connB = createConnection();

            expect(connA.session.searchPath).toEqual(['public']);
            expect(connB.session.searchPath).toEqual(['public']);

            // Change search_path on connA only
            const setMsgs = await sendAndCollect(connA.socket, buildSimpleQuery('SET search_path TO billing, public;'));
            expect(setMsgs.find(m => m.type === 'C').tag).toBe('SET');

            // connA resolves unqualified `users` to billing.users
            const resA = await sendAndCollect(connA.socket, buildSimpleQuery('SELECT email FROM users;'));
            expect(resA.find(m => m.type === 'D').values).toEqual(['billing@example.com']);

            // connB still has search_path = ['public'] and resolves `users` to public.users
            const showB = await sendAndCollect(connB.socket, buildSimpleQuery('SHOW search_path;'));
            expect(showB.find(m => m.type === 'D').values).toEqual(['public']);
            const resB = await sendAndCollect(connB.socket, buildSimpleQuery('SELECT name FROM users;'));
            expect(resB.find(m => m.type === 'D').values).toEqual(['public-alice']);
        });

        test('Persists SET search_path across Simple and Extended Query protocols', async () => {
            const conn = createConnection();

            // Set via Extended Query
            const extSet = await sendAndCollect(conn.socket, buildExtendedQuery('SET search_path TO analytics, public'));
            expect(extSet.some(m => m.type === 'E')).toBe(false);
            expect(conn.session.searchPath).toEqual(['analytics', 'public']);

            // Verify via Extended Query SHOW search_path
            const extShow = await sendAndCollect(conn.socket, buildExtendedQuery('SHOW search_path'));
            expect(extShow.find(m => m.type === 'D').values).toEqual(['analytics, public']);

            // Query unqualified table in analytics via Simple Query
            const simpleSelect = await sendAndCollect(conn.socket, buildSimpleQuery('SELECT kind, score FROM events;'));
            expect(simpleSelect.find(m => m.type === 'D').values).toEqual(['click', '42']);

            // Reset to DEFAULT
            await sendAndCollect(conn.socket, buildSimpleQuery('SET search_path TO DEFAULT;'));
            expect(conn.session.searchPath).toEqual(['public']);
        });
    });

    describe('6.2 Schema Metadata and RowDescription OIDs', () => {
        test('SHOW SCHEMAS and SHOW TABLES include schema_name', async () => {
            const conn = createConnection();

            const schemasMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('SHOW SCHEMAS;'));
            const schemasDesc = schemasMsgs.find(m => m.type === 'T');
            expect(schemasDesc.fields.map(f => f.name)).toEqual(['schema_name']);
            const schemaRows = schemasMsgs.filter(m => m.type === 'D').map(m => m.values[0]);
            expect(schemaRows).toEqual(['analytics', 'billing', 'public']);

            const tablesMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('SHOW TABLES;'));
            const tablesDesc = tablesMsgs.find(m => m.type === 'T');
            expect(tablesDesc.fields.map(f => f.name)).toEqual(['schema_name', 'table_name']);
            const tableRows = tablesMsgs.filter(m => m.type === 'D').map(m => m.values);
            expect(tableRows).toContainEqual(['analytics', 'events']);
            expect(tableRows).toContainEqual(['billing', 'invoices']);
            expect(tableRows).toContainEqual(['public', 'users']);
        });

        test('RowDescription includes deterministic tableOid and columnAttrNum for table columns', async () => {
            const conn = createConnection();
            const msgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery('SELECT id, kind, 1 + 1 AS two FROM analytics.events;')
            );

            const rowDesc = msgs.find(m => m.type === 'T');
            expect(rowDesc).toBeDefined();
            const expectedOid = rowDesc.fields[0].tableOid;
            expect(expectedOid).toBeGreaterThanOrEqual(16384);

            expect(rowDesc.fields[0].name).toBe('id');
            expect(rowDesc.fields[0].tableOid).toBe(expectedOid);
            expect(rowDesc.fields[0].columnAttrNum).toBe(1);

            expect(rowDesc.fields[1].name).toBe('kind');
            expect(rowDesc.fields[1].tableOid).toBe(expectedOid);
            expect(rowDesc.fields[1].columnAttrNum).toBe(2);

            // Computed expression has tableOid 0 and columnAttrNum 0
            expect(rowDesc.fields[2].name).toBe('two');
            expect(rowDesc.fields[2].tableOid).toBe(0);
            expect(rowDesc.fields[2].columnAttrNum).toBe(0);
        });

        test('MessageBuilder.rowDescription encodes tableOid and columnAttrNum into wire bytes', () => {
            const buf = MessageBuilder.rowDescription([
                { name: 'col1', tableOid: 123456, columnAttrNum: 3, typeOid: 23, typeLen: 4, typeMod: -1 }
            ]);
            const parsed = parseBackendMessages(buf);
            expect(parsed[0].fields[0]).toMatchObject({
                name: 'col1',
                tableOid: 123456,
                columnAttrNum: 3,
                typeOid: 23,
                typeLen: 4,
                typeMod: -1
            });
        });
    });

    describe('6.3 Introspection Commands (\\dn, \\dt, \\d, pg_catalog)', () => {
        test('Handles \\dn, \\dt, \\dt schema.*, \\dt *.*, and \\d table', async () => {
            const conn = createConnection();

            // \dn
            const dnMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('\\dn'));
            const dnRows = dnMsgs.filter(m => m.type === 'D').map(m => m.values[0]);
            expect(dnRows).toEqual(['analytics', 'billing', 'public']);

            // \dt (uses session.searchPath = ['public'])
            const dtMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('\\dt'));
            const dtRows = dtMsgs.filter(m => m.type === 'D').map(m => m.values);
            expect(dtRows).toEqual([['public', 'users']]);

            // \dt billing.*
            const dtBillingMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('\\dt billing.*'));
            const dtBillingRows = dtBillingMsgs.filter(m => m.type === 'D').map(m => m.values);
            expect(dtBillingRows).toEqual([
                ['billing', 'invoices'],
                ['billing', 'users']
            ]);

            // \dt *.*
            const dtAllMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('\\dt *.*'));
            const dtAllRows = dtAllMsgs.filter(m => m.type === 'D').map(m => m.values);
            expect(dtAllRows).toEqual([
                ['analytics', 'events'],
                ['billing', 'invoices'],
                ['billing', 'users'],
                ['public', 'users']
            ]);

            // \d analytics.events -> schema-qualified output
            const dMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('\\d analytics.events'));
            const dDesc = dMsgs.find(m => m.type === 'T');
            expect(dDesc.fields.map(f => f.name)).toEqual([
                'schema_name', 'table_name', 'column_name', 'data_type', 'is_not_null', 'constraints', 'indexes'
            ]);
            const dRows = dMsgs.filter(m => m.type === 'D').map(m => m.values);
            expect(dRows[0][0]).toBe('analytics');
            expect(dRows[0][1]).toBe('events');
            expect(dRows[0][2]).toBe('id');
        });

        test('Intercepts pg_catalog queries from psql (pg_namespace, pg_class, pg_attribute)', async () => {
            const conn = createConnection();

            // psql \dn query
            const psqlDn = 'SELECT n.nspname AS "Name", pg_catalog.pg_get_userbyid(n.nspowner) AS "Owner" FROM pg_catalog.pg_namespace n WHERE n.nspname !~ \'^pg_\' ORDER BY 1;';
            const dnMsgs = await sendAndCollect(conn.socket, buildSimpleQuery(psqlDn));
            expect(dnMsgs.find(m => m.type === 'T').fields.map(f => f.name)).toEqual(['Name', 'Owner']);
            expect(dnMsgs.filter(m => m.type === 'D').map(m => m.values[0])).toEqual(['analytics', 'billing', 'information_schema', 'public']);

            // psql \dt analytics.* query (without relkind filter, includes synthetic PK index entry)
            const psqlDtSchema = 'SELECT n.nspname as "Schema", c.relname as "Name", \'table\' as "Type", pg_catalog.pg_get_userbyid(c.relowner) as "Owner" FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname ~ \'^(analytics)$\';';
            const dtSchemaMsgs = await sendAndCollect(conn.socket, buildSimpleQuery(psqlDtSchema));
            expect(dtSchemaMsgs.filter(m => m.type === 'D').map(m => m.values)).toEqual([
                ['analytics', 'events', 'table', 'postgres'],
                ['analytics', 'events_pkey', 'table', 'postgres']
            ]);

            // pg_namespace OIDs
            const nsMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('SELECT oid, nspname FROM pg_catalog.pg_namespace;'));
            const nsRows = nsMsgs.filter(m => m.type === 'D').map(m => m.values);
            expect(nsRows).toContainEqual(['2200', 'public']);

            // pg_attribute by attrelid (look up persistent OID from pg_class)
            const clsMsgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery("SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid WHERE n.nspname = 'analytics' AND c.relname = 'events';")
            );
            const eventsOid = clsMsgs.find(m => m.type === 'D').values[0];
            const attrMsgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery(`SELECT attname, attnum FROM pg_catalog.pg_attribute WHERE attrelid = ${eventsOid};`)
            );
            expect(attrMsgs.filter(m => m.type === 'D').map(m => m.values)).toEqual([
                ['id', '1'],
                ['kind', '2'],
                ['score', '3']
            ]);
        });
    });

    describe('6.4 information_schema Support', () => {
        test('Supports information_schema.schemata, tables, and columns', async () => {
            const conn = createConnection();

            const schemataMsgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery('SELECT schema_name FROM information_schema.schemata ORDER BY 1;')
            );
            expect(schemataMsgs.filter(m => m.type === 'D').map(m => m.values[0])).toEqual([
                'analytics', 'billing', 'information_schema', 'pg_catalog', 'public'
            ]);

            const tablesMsgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery("SELECT table_schema, table_name, table_type FROM information_schema.tables WHERE table_schema = 'billing';")
            );
            expect(tablesMsgs.filter(m => m.type === 'D').map(m => m.values)).toEqual([
                ['billing', 'invoices', 'BASE TABLE'],
                ['billing', 'users', 'BASE TABLE']
            ]);

            const colsMsgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery("SELECT table_schema, table_name, column_name, ordinal_position, is_nullable, data_type FROM information_schema.columns WHERE table_schema = 'analytics' AND table_name = 'events';")
            );
            expect(colsMsgs.filter(m => m.type === 'D').map(m => m.values)).toEqual([
                ['analytics', 'events', 'id', '1', 'NO', 'integer'],
                ['analytics', 'events', 'kind', '2', 'YES', 'text'],
                ['analytics', 'events', 'score', '3', 'YES', 'integer']
            ]);
        });

        test('Hardens introspection against literal hijacking, multi-regex nspname, WHERE validation, and 42P01/42703 SQLSTATEs', async () => {
            const conn = createConnection();

            // String literal containing pg_catalog must NOT be intercepted
            const literalMsgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery("SELECT 'FROM pg_catalog.pg_class' AS msg FROM public.users;")
            );
            expect(literalMsgs.filter(m => m.type === 'D').map(m => m.values)).toEqual([
                ['FROM pg_catalog.pg_class']
            ]);

            // nspname ~ '^(analytics|billing)$' matches both schemas (tables and their synthetic PK indexes)
            const regexMsgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery("SELECT n.nspname, c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid WHERE n.nspname ~ '^(analytics|billing)$' ORDER BY 1, 2;")
            );
            expect(regexMsgs.filter(m => m.type === 'D').map(m => m.values)).toEqual([
                ['analytics', 'events'],
                ['analytics', 'events_pkey'],
                ['billing', 'invoices'],
                ['billing', 'invoices_pkey'],
                ['billing', 'users'],
                ['billing', 'users_pkey']
            ]);

            // relkind = 'v' filters out base tables ('r')
            const viewMsgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery("SELECT relname FROM pg_catalog.pg_class WHERE relkind = 'v';")
            );
            expect(viewMsgs.filter(m => m.type === 'D')).toEqual([]);

            // Unknown column in WHERE raises 42703
            const badColMsgs = await sendAndCollect(
                conn.socket,
                buildSimpleQuery("SELECT tablename FROM pg_catalog.pg_tables WHERE bogus = 'x';")
            );
            const badColErr = badColMsgs.find(m => m.type === 'E');
            expect(badColErr).toBeDefined();
            expect(badColErr.raw).toContain('42703');

            // \d nonexistent raises 42P01
            const missingTableMsgs = await sendAndCollect(conn.socket, buildSimpleQuery('\\d nonexistent_tbl'));
            const missingErr = missingTableMsgs.find(m => m.type === 'E');
            expect(missingErr).toBeDefined();
            expect(missingErr.raw).toContain('42P01');
        });
    });
});
