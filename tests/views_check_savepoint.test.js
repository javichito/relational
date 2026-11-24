import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import parseSql from '../parser/index.js';
import executeSql, { describeSql, getDatabaseManager } from '../execution-engine/index.js';
import { DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { Catalog } from '../catalog/Catalog.js';
import { PgWireServer } from '../networking/pgwire/PgWireServer.js';
import { splitSimpleQueryStatements } from '../networking/pgwire/ProtocolHandler.js';

/**
 * Helper to execute SQL directly against the engine and parse the JSON response.
 * @param {string} sql
 * @param {Object} session
 * @returns {Promise<Object>}
 */
async function runSql(sql, session) {
    const ast = parseSql(sql);
    const raw = await executeSql(ast, session);
    const clean = typeof raw === 'string' && raw.endsWith('\0') ? raw.slice(0, -1) : raw;
    return typeof clean === 'string' ? JSON.parse(clean) : clean;
}

/**
 * Builds a PostgreSQL v3 StartupMessage buffer.
 * @param {Object<string, string>} params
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
 * Builds a PostgreSQL v3 Simple Query ('Q') message buffer.
 * @param {string} sql
 * @returns {Buffer}
 */
function buildSimpleQuery(sql) {
    const strBuf = Buffer.from(`${sql}\0`, 'utf8');
    const header = Buffer.alloc(5);
    header.write('Q', 0, 1, 'ascii');
    header.writeInt32BE(4 + strBuf.length, 1);
    return Buffer.concat([header, strBuf]);
}

/**
 * Parses framed PostgreSQL v3 backend messages from a buffer.
 * @param {Buffer} buf
 * @returns {{ messages: Array<Object>, rest: Buffer }}
 */
function parsePgMessages(buf) {
    const messages = [];
    let offset = 0;
    while (offset + 5 <= buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readInt32BE(offset + 1);
        if (offset + 1 + length > buf.length) break;
        const payload = buf.subarray(offset + 5, offset + 1 + length);
        offset += 1 + length;

        if (type === 'Z') {
            messages.push({ type, status: String.fromCharCode(payload[0]) });
        } else if (type === 'C') {
            messages.push({ type, tag: payload.toString('utf8', 0, payload.length - 1) });
        } else if (type === 'E') {
            const fields = {};
            let p = 0;
            while (p < payload.length && payload[p] !== 0) {
                const code = String.fromCharCode(payload[p++]);
                const end = payload.indexOf(0, p);
                fields[code] = payload.toString('utf8', p, end);
                p = end + 1;
            }
            messages.push({ type, fields });
        } else if (type === 'T') {
            const count = payload.readInt16BE(0);
            const names = [];
            let p = 2;
            for (let i = 0; i < count; i++) {
                const end = payload.indexOf(0, p);
                names.push(payload.toString('utf8', p, end));
                p = end + 1 + 18;
            }
            messages.push({ type, columnNames: names });
        } else if (type === 'D') {
            const count = payload.readInt16BE(0);
            const values = [];
            let p = 2;
            for (let i = 0; i < count; i++) {
                const vlen = payload.readInt32BE(p);
                p += 4;
                if (vlen === -1) {
                    values.push(null);
                } else {
                    values.push(payload.toString('utf8', p, p + vlen));
                    p += vlen;
                }
            }
            messages.push({ type, values });
        } else {
            messages.push({ type });
        }
    }
    return { messages, rest: buf.subarray(offset) };
}

/**
 * Sends a buffer on a PgWire socket and collects messages until ReadyForQuery ('Z').
 * @param {net.Socket} socket
 * @param {Buffer} data
 * @returns {Promise<Array<Object>>}
 */
function sendAndCollect(socket, data) {
    return new Promise((resolve, reject) => {
        let acc = Buffer.alloc(0);
        const collected = [];
        const onData = (chunk) => {
            acc = Buffer.concat([acc, chunk]);
            const { messages, rest } = parsePgMessages(acc);
            acc = rest;
            collected.push(...messages);
            if (collected.some(m => m.type === 'Z')) {
                socket.off('data', onData);
                socket.off('error', onErr);
                resolve(collected);
            }
        };
        const onErr = (err) => {
            socket.off('data', onData);
            reject(err);
        };
        socket.on('data', onData);
        socket.on('error', onErr);
        socket.write(data);
    });
}

const tick = (ms = 25) => new Promise(r => setTimeout(r, ms));

describe('Milestone 3 PR A: Quoted Identifiers, Views, CHECK, Savepoints, Multi-Statement PgWire', () => {
    afterAll(async () => {
        await getDatabaseManager().closeAll();
    });

    describe('1. Quoted Identifier Alias Case Preservation & Lexer SQLSTATE', () => {
        test('preserves exact uppercase case for double-quoted SELECT aliases', async () => {
            const session = { transaction: null };
            const res = await runSql('SELECT 1 AS "TABLE_CAT", 2 AS "Table_Schem", 3 AS Unquoted_Col;', session);
            expect(res.column_names).toEqual(['TABLE_CAT', 'Table_Schem', 'unquoted_col']);
            expect(res.rows).toEqual([[1, 2, 3]]);
        });

        test('throws SQLSTATE 42601 for zero-length "" and unterminated quoted identifier', () => {
            expect(() => parseSql('SELECT ""')).toThrow(/Zero-length delimited identifier/);
            try {
                parseSql('SELECT ""');
            } catch (e) {
                expect(e.sqlState).toBe('42601');
            }

            try {
                parseSql('SELECT "unterminated');
            } catch (e) {
                expect(e.sqlState).toBe('42601');
            }
        });
    });

    describe('2. CHECK Constraints SQLSTATE 23514 & MANIFEST Persistence', () => {
        test('enforces CHECK constraints with SQLSTATE 23514 on INSERT and UPDATE', async () => {
            const session = { transaction: null };
            await runSql('DROP TABLE IF EXISTS chk_sqlstate_t;', session);
            await runSql(
                'CREATE TABLE chk_sqlstate_t (id INTEGER PRIMARY KEY, score INTEGER CONSTRAINT chk_score CHECK (score >= 0 AND score <= 100));',
                session
            );

            await runSql('INSERT INTO chk_sqlstate_t VALUES (1, 50);', session);
            await runSql('INSERT INTO chk_sqlstate_t VALUES (2, NULL);', session);

            await expect(runSql('INSERT INTO chk_sqlstate_t VALUES (3, 150);', session))
                .rejects.toMatchObject({ sqlState: '23514' });

            await expect(runSql('UPDATE chk_sqlstate_t SET score = -1 WHERE id = 1;', session))
                .rejects.toMatchObject({ sqlState: '23514' });

            await runSql('DROP TABLE chk_sqlstate_t;', session);
        });

        test('persists Views and CHECK constraints across Catalog restart and compactManifest()', async () => {
            const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-vcs-manifest-'));
            try {
                const cat1 = new Catalog(tmpDir);
                await cat1.open();
                const ast = parseSql('CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER CHECK (qty > 0));');
                const cols = ast.expressions.filter(e => e.type === 'COLUMN_DEFINITION');
                await cat1.createTable('public', 'items', cols, {
                    primaryKeyColumns: ['id'],
                    checkConstraints: ast.checkConstraints
                });
                await cat1.createView(
                    'public',
                    'positive_items',
                    'SELECT id, qty FROM items WHERE qty > 10',
                    [{ name: 'id', dataType: 'INTEGER' }, { name: 'qty', dataType: 'INTEGER' }],
                    ['item_id', 'item_qty']
                );
                await cat1.compactManifest();
                await cat1.close();

                const cat2 = new Catalog(tmpDir);
                await cat2.open();
                const reloadedTable = cat2.resolveTable('public', 'items');
                expect(reloadedTable).not.toBeNull();
                expect(reloadedTable.checkConstraints).toHaveLength(1);
                expect(reloadedTable.checkConstraints[0].name).toBe('items_qty_check');

                const reloadedView = cat2.resolveView('public', 'positive_items');
                expect(reloadedView).not.toBeNull();
                expect(reloadedView.querySql).toBe('SELECT id, qty FROM items WHERE qty > 10');
                expect(reloadedView.columnAliases).toEqual(['item_id', 'item_qty']);
                expect(reloadedView.columns.map(c => c.name)).toEqual(['id', 'qty']);
                await cat2.close();
            } finally {
                await fs.rm(tmpDir, { recursive: true, force: true });
            }
        });
    });

    describe('3. Savepoints: SQLSTATEs, Row Lock Release, and MVCC Snapshot Preservation', () => {
        test('throws 25P01 outside transaction and 3B001 for non-existent savepoint', async () => {
            const session = { transaction: null, trackFailedTransaction: true };
            await expect(runSql('SAVEPOINT sp1;', session)).rejects.toMatchObject({ sqlState: '25P01' });
            await expect(runSql('ROLLBACK TO SAVEPOINT sp1;', session)).rejects.toMatchObject({ sqlState: '25P01' });
            await expect(runSql('RELEASE SAVEPOINT sp1;', session)).rejects.toMatchObject({ sqlState: '25P01' });

            await runSql('BEGIN;', session);
            await runSql('SAVEPOINT sp1;', session);
            await expect(runSql('ROLLBACK TO SAVEPOINT missing_sp;', session)).rejects.toMatchObject({ sqlState: '3B001' });
            // Transaction is now aborted, but ROLLBACK TO SAVEPOINT sp1 recovers it
            await runSql('ROLLBACK TO SAVEPOINT sp1;', session);
            await expect(runSql('RELEASE SAVEPOINT missing_sp;', session)).rejects.toMatchObject({ sqlState: '3B001' });
            await runSql('ROLLBACK;', session);
        });

        test('ROLLBACK TO SAVEPOINT releases post-savepoint row locks while keeping pre-savepoint locks', async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS sp_locks;', admin);
            await runSql('CREATE TABLE sp_locks (id INTEGER PRIMARY KEY, val INTEGER);', admin);
            await runSql('INSERT INTO sp_locks VALUES (1, 10), (2, 20);', admin);

            const t1 = { transaction: null, trackFailedTransaction: true };
            const t2 = { transaction: null, trackFailedTransaction: true };

            await runSql('BEGIN;', t1);
            await runSql('SELECT id FROM sp_locks WHERE id = 1 FOR UPDATE;', t1);
            await runSql('SAVEPOINT after_lock1;', t1);
            await runSql('SELECT id FROM sp_locks WHERE id = 2 FOR UPDATE;', t1);
            expect(db.lockManager.getHeldLockCount(t1.transaction.txId)).toBe(2);

            await runSql('BEGIN;', t2);
            let t2AcquiredLock2 = false;
            const t2Wait = runSql('SELECT id FROM sp_locks WHERE id = 2 FOR UPDATE;', t2).then(res => {
                t2AcquiredLock2 = true;
                return res;
            });

            await tick(25);
            expect(t2AcquiredLock2).toBe(false);

            // Rolling back to after_lock1 releases lock on id=2, unblocking t2, while keeping lock on id=1
            await runSql('ROLLBACK TO SAVEPOINT after_lock1;', t1);
            expect(db.lockManager.getHeldLockCount(t1.transaction.txId)).toBe(1);

            const t2Res = await t2Wait;
            expect(t2AcquiredLock2).toBe(true);
            expect(t2Res.rows).toEqual([[2]]);

            await runSql('COMMIT;', t2);
            await runSql('COMMIT;', t1);
            await runSql('DROP TABLE sp_locks;', admin);
        });

        test('ROLLBACK TO SAVEPOINT after error preserves REPEATABLE READ MVCC snapshot', async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS sp_mvcc;', admin);
            await runSql('CREATE TABLE sp_mvcc (id INTEGER PRIMARY KEY, val INTEGER);', admin);
            await runSql('INSERT INTO sp_mvcc VALUES (1, 100);', admin);

            const t1 = { transaction: null, trackFailedTransaction: true };
            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', t1);

            const before = await runSql('SELECT val FROM sp_mvcc WHERE id = 1;', t1);
            expect(before.rows).toEqual([[100]]);
            const origReadTs = t1.transaction.snapshot.readTs;

            await runSql('SAVEPOINT s1;', t1);
            // Concurrent writer updates row 1 after t1 acquired its snapshot
            await runSql('UPDATE sp_mvcc SET val = 999 WHERE id = 1;', admin);

            // Trigger an error in t1, then recover via ROLLBACK TO SAVEPOINT
            await expect(runSql('SELECT 1 / 0;', t1)).rejects.toThrow();
            expect(t1.transaction.failed).toBe(true);

            await runSql('ROLLBACK TO SAVEPOINT s1;', t1);
            expect(t1.transaction.failed).toBe(false);
            expect(t1.transaction.snapshot.readTs).toBe(origReadTs);

            // t1 must still observe its original snapshot (100), not 999
            const after = await runSql('SELECT val FROM sp_mvcc WHERE id = 1;', t1);
            expect(after.rows).toEqual([[100]]);

            await runSql('COMMIT;', t1);
            await runSql('DROP TABLE sp_mvcc;', admin);
        });
    });

    describe('4. Multi-Statement Simple Query (\'Q\') & PgWire Command Tags', () => {
        test('splitSimpleQueryStatements ignores semicolons in strings, quoted identifiers, and comments', () => {
            const sql = `
                SELECT 'a;b' AS "c;d"; -- comment ; ignored
                /* block ; /* nested ; */ comment */
                SELECT 2;
            `;
            const parts = splitSimpleQueryStatements(sql);
            expect(parts).toHaveLength(2);
            expect(parts[0]).toContain("'a;b'");
            expect(parts[1]).toContain('SELECT 2');
        });

        test('executes multi-statement Simple Query over PgWire and stops on error', async () => {
            const server = new PgWireServer(0);
            await new Promise((resolve) => {
                server.start();
                server.server.once('listening', resolve);
            });
            const port = server.server.address().port;
            const socket = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => socket.once('connect', resolve));

            try {
                // Handshake
                await sendAndCollect(socket, buildStartupMessage());

                // Multi-statement Simple Query: SELECT 1; SELECT 2
                const multiMsgs = await sendAndCollect(socket, buildSimpleQuery("SELECT 1 AS \"A\"; SELECT 'x;y' AS \"B\""));
                const rowDescs = multiMsgs.filter(m => m.type === 'T');
                const dataRows = multiMsgs.filter(m => m.type === 'D');
                const completes = multiMsgs.filter(m => m.type === 'C');
                const readys = multiMsgs.filter(m => m.type === 'Z');

                expect(rowDescs.map(r => r.columnNames)).toEqual([['A'], ['B']]);
                expect(dataRows.map(d => d.values)).toEqual([['1'], ['x;y']]);
                expect(completes.map(c => c.tag)).toEqual(['SELECT 1', 'SELECT 1']);
                expect(readys).toHaveLength(1);
                expect(readys[0].status).toBe('I');

                // Multi-statement with error in middle: stops after 2nd statement
                const errMsgs = await sendAndCollect(socket, buildSimpleQuery('SELECT 10; SELECT 1 / 0; SELECT 30'));
                expect(errMsgs.filter(m => m.type === 'D').map(d => d.values)).toEqual([['10']]);
                expect(errMsgs.filter(m => m.type === 'E')).toHaveLength(1);
                expect(errMsgs.filter(m => m.type === 'E')[0].fields.C).toBe('22012');
                expect(errMsgs.filter(m => m.type === 'Z')).toHaveLength(1);

                // Command tags for CREATE VIEW, DROP VIEW, SAVEPOINT, ROLLBACK TO SAVEPOINT, RELEASE
                const vMsgs = await sendAndCollect(socket, buildSimpleQuery('CREATE VIEW pg_tag_v AS SELECT 1 AS x; DROP VIEW pg_tag_v'));
                expect(vMsgs.filter(m => m.type === 'C').map(c => c.tag)).toEqual(['CREATE VIEW', 'DROP VIEW']);

                const spMsgs = await sendAndCollect(
                    socket,
                    buildSimpleQuery('BEGIN; SAVEPOINT p1; ROLLBACK TO SAVEPOINT p1; RELEASE SAVEPOINT p1; COMMIT')
                );
                expect(spMsgs.filter(m => m.type === 'C').map(c => c.tag)).toEqual([
                    'BEGIN', 'SAVEPOINT', 'ROLLBACK', 'RELEASE', 'COMMIT'
                ]);
                expect(spMsgs.find(m => m.type === 'Z').status).toBe('I');
            } finally {
                socket.destroy();
                await new Promise((resolve) => server.server.close(resolve));
            }
        });
    });

    describe('5. ACID Transactional Views (viewOverlay) & Extended Query Describe', () => {
        /**
         * Builds a pipelined PgWire Extended Query sequence (Parse + Describe + Bind + Execute + Sync).
         * @param {string} sql
         * @returns {Buffer}
         */
        function buildExtendedQueryFlow(sql) {
            const frame = (type, bodyBuf) => {
                const hdr = Buffer.alloc(5);
                hdr.write(type, 0, 1, 'ascii');
                hdr.writeInt32BE(4 + bodyBuf.length, 1);
                return Buffer.concat([hdr, bodyBuf]);
            };
            const parseBody = Buffer.concat([Buffer.from('\0', 'utf8'), Buffer.from(`${sql}\0`, 'utf8'), Buffer.from([0, 0])]);
            const describeBody = Buffer.from('S\0', 'utf8');
            const bindBody = Buffer.concat([Buffer.from('\0\0', 'utf8'), Buffer.from([0, 0, 0, 0, 0, 0])]);
            const execBody = Buffer.concat([Buffer.from('\0', 'utf8'), Buffer.from([0, 0, 0, 0])]);
            return Buffer.concat([
                frame('P', parseBody),
                frame('D', describeBody),
                frame('B', bindBody),
                frame('E', execBody),
                frame('S', Buffer.alloc(0))
            ]);
        }

        test('isolates uncommitted views per session, supports describeSql on BoundDerivedTable, and detects commit conflicts', async () => {
            const admin = { transaction: null };
            await runSql('DROP VIEW IF EXISTS tx_iso_v;', admin);
            await runSql('DROP VIEW IF EXISTS conflict_v;', admin);
            await runSql('DROP TABLE IF EXISTS tx_view_base;', admin);
            await runSql('CREATE TABLE tx_view_base (id INTEGER PRIMARY KEY, amt NUMERIC(10, 2));', admin);
            await runSql('INSERT INTO tx_view_base VALUES (1, 25.50), (2, 74.50);', admin);

            const sA = { transaction: null, trackFailedTransaction: true };
            const sB = { transaction: null, trackFailedTransaction: true };

            await runSql('BEGIN;', sA);
            await runSql('BEGIN;', sB);

            // Session A creates uncommitted view
            await runSql('CREATE VIEW tx_iso_v (vid, total) AS SELECT id, amt * 2 FROM tx_view_base;', sA);

            // Session A sees accurate Describe metadata via BoundDerivedTable
            const desc = describeSql(parseSql('SELECT vid, total FROM tx_iso_v WHERE vid = 1;'), sA);
            expect(desc.resultColumns.map(c => ({ name: c.name, dataType: c.dataType }))).toEqual([
                { name: 'vid', dataType: 'INTEGER' },
                { name: 'total', dataType: 'NUMERIC' }
            ]);
            const resA = await runSql('SELECT vid, total FROM tx_iso_v ORDER BY vid;', sA);
            expect(resA.rows).toEqual([[1, '51'], [2, '149']]);

            // Session B cannot see Session A's uncommitted view
            await expect(runSql('SELECT * FROM tx_iso_v;', sB)).rejects.toMatchObject({ sqlState: '42P01' });

            // Session B recovers or uses its own clean tx to create+drop the same view name without interfering with Session A
            const sB2 = { transaction: null, trackFailedTransaction: true };
            await runSql('ROLLBACK;', sB);
            await runSql('BEGIN;', sB2);
            await runSql('CREATE VIEW tx_iso_v (x) AS SELECT 99;', sB2);
            const resB2 = await runSql('SELECT x FROM tx_iso_v;', sB2);
            expect(resB2.rows).toEqual([[99]]);
            await runSql('DROP VIEW tx_iso_v;', sB2);
            await runSql('COMMIT;', sB2);

            // Session A drops its own transient view and commits cleanly
            await runSql('DROP VIEW tx_iso_v;', sA);
            await runSql('COMMIT;', sA);

            await expect(runSql('SELECT * FROM tx_iso_v;', admin)).rejects.toMatchObject({ sqlState: '42P01' });

            // Concurrent creation of the same view without dropping triggers commit-time 42P07 on the second committer
            const c1 = { transaction: null, trackFailedTransaction: true };
            const c2 = { transaction: null, trackFailedTransaction: true };
            await runSql('BEGIN;', c1);
            await runSql('BEGIN;', c2);
            await runSql('CREATE VIEW conflict_v AS SELECT id FROM tx_view_base;', c1);
            await runSql('CREATE VIEW conflict_v AS SELECT id FROM tx_view_base;', c2);
            await runSql('COMMIT;', c1);
            await expect(runSql('COMMIT;', c2)).rejects.toMatchObject({ sqlState: '42P07' });

            await runSql('DROP VIEW conflict_v;', admin);
            await runSql('DROP TABLE tx_view_base;', admin);
        });

        test('executes PgWire Extended Query Describe/Execute against uncommitted views inside a transaction', async () => {
            const server = new PgWireServer(0);
            await new Promise((resolve) => {
                server.start();
                server.server.once('listening', resolve);
            });
            const port = server.server.address().port;
            const socket = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => socket.once('connect', resolve));

            try {
                await sendAndCollect(socket, buildStartupMessage());
                await sendAndCollect(socket, buildSimpleQuery('BEGIN; CREATE VIEW pg_ext_v (k, v) AS SELECT 7, 42;'));

                const extMsgs = await sendAndCollect(socket, buildExtendedQueryFlow('SELECT k, v FROM pg_ext_v'));
                expect(extMsgs.find(m => m.type === 'T')?.columnNames).toEqual(['k', 'v']);
                expect(extMsgs.filter(m => m.type === 'D').map(d => d.values)).toEqual([['7', '42']]);
                expect(extMsgs.find(m => m.type === 'E')).toBeUndefined();
                expect(extMsgs.find(m => m.type === 'Z')?.status).toBe('T');

                const endMsgs = await sendAndCollect(socket, buildSimpleQuery('DROP VIEW pg_ext_v; COMMIT;'));
                expect(endMsgs.filter(m => m.type === 'C').map(c => c.tag)).toEqual(['DROP VIEW', 'COMMIT']);
                expect(endMsgs.find(m => m.type === 'Z')?.status).toBe('I');
            } finally {
                socket.destroy();
                await new Promise((resolve) => server.server.close(resolve));
            }
        });
    });
});
