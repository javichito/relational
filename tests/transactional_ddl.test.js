import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SERVER_PATH = path.resolve(__dirname, '../index.js');

/**
 * Spawn an isolated server subprocess on a custom data directory and TCP JSON port.
 * @param {string} dataDir - Isolated DATA_DIR path
 * @param {number} port - TCP JSON server port
 * @returns {Promise<import('node:child_process').ChildProcess>}
 */
async function spawnIsolatedServer(dataDir, port) {
    const child = spawn(process.execPath, [SERVER_PATH], {
        env: {
            ...process.env,
            DATA_DIR: dataDir,
            ENABLE_LEGACY_TCP: 'true',
            PORT: String(port),
            PG_WIRE_PORT: '0'
        },
        stdio: ['ignore', 'pipe', 'pipe']
    });
    child.stdout.on('data', () => {});
    child.stderr.on('data', () => {});

    for (let i = 0; i < 40; i++) {
        try {
            await new Promise((resolve, reject) => {
                const sock = new net.Socket();
                sock.connect(port, '127.0.0.1', () => {
                    sock.end();
                    resolve();
                });
                sock.on('error', reject);
            });
            return child;
        } catch {
            await new Promise(r => setTimeout(r, 150));
        }
    }
    child.kill('SIGKILL');
    throw new Error(`Isolated server failed to start on port ${port}`);
}

/**
 * Terminate an isolated server subprocess cleanly so MANIFEST/WAL flush before restart.
 * @param {import('node:child_process').ChildProcess|null} child - Server process
 * @returns {Promise<void>}
 */
async function stopIsolatedServer(child) {
    if (!child || child.killed) return;
    await new Promise((resolve) => {
        const timer = setTimeout(() => {
            child.kill('SIGKILL');
            resolve();
        }, 4000);
        child.once('exit', () => {
            clearTimeout(timer);
            resolve();
        });
        child.kill('SIGTERM');
    });
}

/**
 * Execute a SQL statement over a persistent TCP JSON socket and parse its response object.
 * @param {net.Socket} sock - Connected TCP socket
 * @param {string} sql - SQL query string
 * @returns {Promise<Object>} Parsed JSON response
 */
function tcpQuery(sock, sql) {
    return new Promise((resolve, reject) => {
        let buf = '';
        const onData = (chunk) => {
            buf += chunk.toString();
            if (buf.endsWith('\0')) {
                cleanup();
                resolve(JSON.parse(buf.slice(0, -1)));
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
        sock.write(`${sql}\0`);
    });
}

describe('Transactional DDL: isolation, conflicts, and persistence', () => {
    let tempDir;
    let parseSql;
    let executeSql;
    let shutdown;

    /**
     * Execute SQL against the in-process engine using the given session and parse JSON output.
     * @param {string} sql - SQL statement text
     * @param {Object} session - Client session state object
     * @returns {Promise<Object>} Parsed execution result
     */
    async function queryInSession(sql, session) {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session);
        const clean = typeof raw === 'string' && raw.endsWith('\0') ? raw.slice(0, -1) : raw;
        return typeof clean === 'string' ? JSON.parse(clean) : clean;
    }

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-tx-ddl-'));
        process.env.DATA_DIR = tempDir;

        const parserMod = await import('../parser/index.js');
        parseSql = parserMod.default;

        const execMod = await import('../execution-engine/index.js');
        executeSql = execMod.default;
        shutdown = execMod.shutdown;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir) {
            await fs.rm(tempDir, { recursive: true, force: true });
        }
    });

    test('isolates uncommitted CREATE/DROP/INDEX DDL across concurrent sessions until COMMIT', async () => {
        const sessA = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
        const sessB = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };

        // Session A creates schema, table, unique index, and inserts rows inside a transaction
        await queryInSession('BEGIN;', sessA);
        await queryInSession('CREATE SCHEMA iso_s;', sessA);
        await queryInSession('CREATE TABLE iso_s.accounts (id INTEGER PRIMARY KEY, code VARCHAR(16));', sessA);
        await queryInSession('CREATE UNIQUE INDEX idx_iso_code ON iso_s.accounts (code);', sessA);
        await queryInSession("INSERT INTO iso_s.accounts VALUES (1, 'A1'), (2, 'A2');", sessA);

        // Session A sees its own uncommitted objects and rows
        const aOwn = await queryInSession('SELECT id, code FROM iso_s.accounts ORDER BY id;', sessA);
        expect(aOwn.rows).toEqual([[1, 'A1'], [2, 'A2']]);

        // Session B must NOT observe uncommitted schema, table, index, or pg_class entries
        await expect(queryInSession('SELECT * FROM iso_s.accounts;', sessB)).rejects.toThrow(/doesn't exist/i);
        const bSchemas = await queryInSession('SHOW SCHEMAS;', sessB);
        expect(bSchemas.rows.map(r => r[0])).not.toContain('iso_s');
        const bTables = await queryInSession('SHOW TABLES;', sessB);
        expect(bTables.rows.some(r => r[0] === 'iso_s' && r[1] === 'accounts')).toBe(false);
        const bPgClass = await queryInSession(
            "SELECT relname FROM pg_catalog.pg_class WHERE relname IN ('accounts', 'idx_iso_code');",
            sessB
        );
        expect(bPgClass.rows).toEqual([]);

        // Commit Session A -> Session B immediately sees everything
        await queryInSession('COMMIT;', sessA);
        const bVisible = await queryInSession('SELECT id, code FROM iso_s.accounts ORDER BY id;', sessB);
        expect(bVisible.rows).toEqual([[1, 'A1'], [2, 'A2']]);
        const bIndexes = await queryInSession('SHOW INDEXES FROM iso_s.accounts;', sessB);
        expect(bIndexes.rows.some(r => r[0] === 'idx_iso_code')).toBe(true);
        const bPgClassAfter = await queryInSession("SELECT relname FROM pg_catalog.pg_class WHERE relname = 'accounts';", sessB);
        expect(bPgClassAfter.rows).toEqual([['accounts']]);

        // Session A drops table and index uncommitted -> holds ACCESS EXCLUSIVE lock until COMMIT/ROLLBACK
        await queryInSession('BEGIN;', sessA);
        await queryInSession('DROP INDEX iso_s.idx_iso_code;', sessA);
        await queryInSession('DROP TABLE iso_s.accounts;', sessA);
        // Probe dropped visibility inside a savepoint so the expected error doesn't abort sessA's transaction
        await queryInSession('SAVEPOINT sp_drop_chk;', sessA);
        await expect(queryInSession('SELECT * FROM iso_s.accounts;', sessA)).rejects.toThrow(/doesn't exist/i);
        await queryInSession('ROLLBACK TO SAVEPOINT sp_drop_chk;', sessA);

        // Concurrent reader blocks on ACCESS EXCLUSIVE until sessA finishes
        await queryInSession("SET lock_timeout = '40ms';", sessB);
        await expect(queryInSession('SELECT id FROM iso_s.accounts ORDER BY id;', sessB)).rejects.toMatchObject({ sqlState: '55P03' });
        await queryInSession("SET lock_timeout = '0';", sessB);

        const bBlockedSelect = queryInSession('SELECT id FROM iso_s.accounts ORDER BY id;', sessB);
        await new Promise(resolve => setTimeout(resolve, 25));
        await queryInSession('COMMIT;', sessA);
        await expect(bBlockedSelect).rejects.toMatchObject({ sqlState: '42P01' });
        await queryInSession('DROP SCHEMA iso_s CASCADE;', sessB);
    });

    test('detects concurrent conflicting CREATE TABLE and DROP TABLE at COMMIT cleanly', async () => {
        const sessA = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
        const sessB = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };

        // Concurrent CREATE TABLE of the same name -> second committer fails with 42P07
        await queryInSession('BEGIN;', sessA);
        await queryInSession('BEGIN;', sessB);
        await queryInSession('CREATE TABLE race_tbl (id INTEGER PRIMARY KEY);', sessA);
        await queryInSession('INSERT INTO race_tbl VALUES (1);', sessA);
        await queryInSession('CREATE TABLE race_tbl (id INTEGER PRIMARY KEY);', sessB);
        await queryInSession('INSERT INTO race_tbl VALUES (99);', sessB);

        await queryInSession('COMMIT;', sessA);
        await expect(queryInSession('COMMIT;', sessB)).rejects.toMatchObject({ sqlState: '42P07' });
        expect(sessB.transaction).toBeNull();

        // Session A's committed table and row remain intact
        const afterRace = await queryInSession('SELECT id FROM race_tbl;', sessA);
        expect(afterRace.rows).toEqual([[1]]);

        // Concurrent DROP TABLE vs UPDATE -> UPDATE blocks until DROP TABLE commits, then sees 42P01
        await queryInSession('BEGIN;', sessA);
        await queryInSession('BEGIN;', sessB);
        await queryInSession('DROP TABLE race_tbl;', sessA);
        const bUpdateBlocked = queryInSession('UPDATE race_tbl SET id = 2 WHERE id = 1;', sessB);
        await new Promise(resolve => setTimeout(resolve, 25));

        await queryInSession('COMMIT;', sessA);
        await expect(bUpdateBlocked).rejects.toMatchObject({ sqlState: '42P01' });
        await queryInSession('ROLLBACK;', sessB);
        expect(sessB.transaction).toBeNull();
        await expect(queryInSession('SELECT * FROM race_tbl;', sessA)).rejects.toThrow(/doesn't exist/i);
    });

    test('persists committed transactional DDL across full server restarts and discards rolled-back DDL', async () => {
        const restartDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-tx-ddl-restart-'));
        const port = 24455;
        let server = null;
        let sock = null;
        try {
            server = await spawnIsolatedServer(restartDir, port);
            sock = await new Promise((resolve, reject) => {
                const s = new net.Socket();
                s.connect(port, '127.0.0.1', () => resolve(s));
                s.on('error', reject);
            });

            // Rolled-back transactional DDL leaves zero artifacts after restart
            expect((await tcpQuery(sock, 'BEGIN;')).status).toBe('ok');
            expect((await tcpQuery(sock, 'CREATE SCHEMA ghost_s;')).status).toBe('ok');
            expect((await tcpQuery(sock, 'CREATE TABLE ghost_s.g (id INTEGER PRIMARY KEY);')).status).toBe('ok');
            expect((await tcpQuery(sock, 'INSERT INTO ghost_s.g VALUES (1);')).status).toBe('ok');
            expect((await tcpQuery(sock, 'ROLLBACK;')).status).toBe('ok');

            // Committed multi-step transactional DDL survives restart
            expect((await tcpQuery(sock, 'BEGIN;')).status).toBe('ok');
            expect((await tcpQuery(sock, 'CREATE SCHEMA persist_s;')).status).toBe('ok');
            expect((await tcpQuery(sock, 'CREATE TABLE persist_s.items (id INTEGER, code VARCHAR(16));')).status).toBe('ok');
            expect((await tcpQuery(sock, "INSERT INTO persist_s.items VALUES (1, 'k1'), (2, 'k2');")).status).toBe('ok');
            expect((await tcpQuery(sock, 'ALTER TABLE persist_s.items ADD PRIMARY KEY (id);')).status).toBe('ok');
            expect((await tcpQuery(sock, 'CREATE UNIQUE INDEX idx_persist_code ON persist_s.items (code);')).status).toBe('ok');
            expect((await tcpQuery(sock, "INSERT INTO persist_s.items VALUES (3, 'k3');")).status).toBe('ok');
            expect((await tcpQuery(sock, 'COMMIT;')).status).toBe('ok');

            sock.destroy();
            sock = null;
            await stopIsolatedServer(server);
            server = null;

            server = await spawnIsolatedServer(restartDir, port);
            sock = await new Promise((resolve, reject) => {
                const s = new net.Socket();
                s.connect(port, '127.0.0.1', () => resolve(s));
                s.on('error', reject);
            });

            const ghostRes = await tcpQuery(sock, 'SELECT * FROM ghost_s.g;');
            expect(ghostRes.status).toBe('error');

            const rowsRes = await tcpQuery(sock, 'SELECT id, code FROM persist_s.items ORDER BY id;');
            expect(rowsRes.status).toBe('ok');
            expect(rowsRes.rows).toEqual([[1, 'k1'], [2, 'k2'], [3, 'k3']]);

            // Unique index and PK constraints remain active after restart
            const dupCodeRes = await tcpQuery(sock, "INSERT INTO persist_s.items VALUES (4, 'k2');");
            expect(dupCodeRes.status).toBe('error');

            const dupPkRes = await tcpQuery(sock, "INSERT INTO persist_s.items VALUES (1, 'k4');");
            expect(dupPkRes.status).toBe('error');
        } finally {
            if (sock) sock.destroy();
            await stopIsolatedServer(server);
            await fs.rm(restartDir, { recursive: true, force: true });
        }
    }, 25000);
});
