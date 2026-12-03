import fs from 'fs';
import os from 'os';
import path from 'path';
import { GucRegistry, GUC_DEFINITIONS } from '../execution-engine/GucRegistry.js';

describe('GucRegistry Unit Tests', () => {
    test('initializes with expected defaults for all registered parameters', () => {
        const reg = new GucRegistry();
        expect(reg.get('search_path')).toBe('public');
        expect(reg.get('client_encoding')).toBe('UTF8');
        expect(reg.get('server_encoding')).toBe('UTF8');
        expect(reg.get('server_version')).toBe('15.0');
        expect(reg.get('extra_float_digits')).toBe('0');
        expect(reg.get('application_name')).toBe('');
        expect(reg.get('TimeZone')).toBe('UTC');
        expect(reg.get('DateStyle')).toBe('ISO, MDY');
        expect(reg.get('standard_conforming_strings')).toBe('on');
        expect(reg.get('integer_datetimes')).toBe('on');
        expect(reg.get('intervalstyle')).toBe('postgres');
        expect(reg.get('statement_timeout')).toBe('0');
        expect(reg.get('lock_timeout')).toBe('0');
        expect(reg.get('idle_in_transaction_session_timeout')).toBe('0');
        expect(reg.get('default_transaction_isolation')).toBe('read committed');
        expect(reg.get('transaction_isolation')).toBe('read committed');
    });

    test('parameter names are case-insensitive', () => {
        const reg = new GucRegistry();
        expect(reg.has('TIMEZONE')).toBe(true);
        expect(reg.has('TimeZone')).toBe(true);
        expect(reg.has('timezone')).toBe(true);
        reg.set('TIMEZONE', 'Europe/Madrid');
        expect(reg.get('timezone')).toBe('Europe/Madrid');
        expect(reg.get('TimeZone')).toBe('Europe/Madrid');
        reg.reset('TimeZone');
        expect(reg.get('TIMEZONE')).toBe('UTC');
    });

    test('unknown parameters throw ValidationError on get/set/reset and return null on getOrNull', () => {
        const reg = new GucRegistry();
        expect(reg.has('nonexistent_guc')).toBe(false);
        expect(reg.getOrNull('nonexistent_guc')).toBeNull();
        expect(() => reg.get('nonexistent_guc')).toThrow(/unrecognized configuration parameter/);
        expect(() => reg.set('nonexistent_guc', '1')).toThrow(/unrecognized configuration parameter/);
        expect(() => reg.reset('nonexistent_guc')).toThrow(/unrecognized configuration parameter/);
    });

    test('read-only parameters cannot be modified or reset', () => {
        const reg = new GucRegistry();
        for (const name of ['server_version', 'server_encoding', 'integer_datetimes', 'is_superuser', 'relational_version']) {
            expect(() => reg.set(name, 'foo')).toThrow(/cannot be changed/);
            expect(() => reg.reset(name)).toThrow(/cannot be changed/);
        }
    });

    test('validators accept valid values and reject invalid values', () => {
        const reg = new GucRegistry();

        // extra_float_digits
        expect(reg.set('extra_float_digits', -15)).toBe('-15');
        expect(reg.set('extra_float_digits', '3')).toBe('3');
        expect(() => reg.set('extra_float_digits', 4)).toThrow(/extra_float_digits/);
        expect(() => reg.set('extra_float_digits', -16)).toThrow(/extra_float_digits/);
        expect(() => reg.set('extra_float_digits', 'abc')).toThrow(/extra_float_digits/);
        expect(() => reg.set('extra_float_digits', '1.5')).toThrow(/extra_float_digits/);

        // client_encoding
        expect(reg.set('client_encoding', 'utf-8')).toBe('UTF8');
        expect(reg.set('client_encoding', 'latin1')).toBe('LATIN1');
        expect(() => reg.set('client_encoding', 'BAD_ENCODING')).toThrow(/client_encoding/);

        // TimeZone
        expect(reg.set('TimeZone', 'utc')).toBe('UTC');
        expect(reg.set('TimeZone', 'America/New_York')).toBe('America/New_York');
        expect(reg.set('TimeZone', '+02:00')).toBe('+02:00');
        expect(reg.set('TimeZone', 'localtime')).toBe('localtime');
        expect(() => reg.set('TimeZone', 'Mars/Olympus_Mons')).toThrow(/TimeZone/);
        expect(() => reg.set('TimeZone', '')).toThrow(/TimeZone/);

        // DateStyle
        expect(reg.set('DateStyle', 'postgres, dmy')).toBe('Postgres, DMY');
        expect(reg.set('DateStyle', 'YMD')).toBe('ISO, YMD');
        expect(reg.set('DateStyle', 'SQL')).toBe('SQL, MDY');
        expect(() => reg.set('DateStyle', 'INVALID')).toThrow(/DateStyle/);
        expect(() => reg.set('DateStyle', 'ISO, Postgres')).toThrow(/DateStyle/);

        // standard_conforming_strings
        expect(reg.set('standard_conforming_strings', 'false')).toBe('off');
        expect(reg.set('standard_conforming_strings', true)).toBe('on');
        expect(reg.set('standard_conforming_strings', '0')).toBe('off');
        expect(reg.set('standard_conforming_strings', 'yes')).toBe('on');
        expect(() => reg.set('standard_conforming_strings', 'maybe')).toThrow(/standard_conforming_strings/);

        // intervalstyle
        expect(reg.set('intervalstyle', 'ISO_8601')).toBe('iso_8601');
        expect(() => reg.set('intervalstyle', 'unknown_style')).toThrow(/intervalstyle/);

        // timeouts
        expect(reg.set('statement_timeout', '500')).toBe('500');
        expect(reg.set('statement_timeout', '5s')).toBe('5000');
        expect(reg.set('lock_timeout', '2min')).toBe('120000');
        expect(() => reg.set('idle_in_transaction_session_timeout', '-1')).toThrow(/idle_in_transaction_session_timeout/);
        expect(() => reg.set('statement_timeout', 'fast')).toThrow(/statement_timeout/);

        // isolation levels
        expect(reg.set('transaction_isolation', 'SERIALIZABLE')).toBe('serializable');
        expect(reg.set('default_transaction_isolation', 'Repeatable  Read')).toBe('repeatable read');
        expect(() => reg.set('transaction_isolation', 'snapshot')).toThrow(/transaction_isolation/);

        // search_path
        expect(() => reg.set('search_path', '')).toThrow(/empty/);
        expect(() => reg.set('search_path', 'rel_catalog')).toThrow(/system schema/);
    });

    test('getAll returns all definitions sorted alphabetically', () => {
        const reg = new GucRegistry();
        const all = reg.getAll();
        expect(all.length).toBe(Object.keys(GUC_DEFINITIONS).length);
        const names = all.map(item => item.name.toLowerCase());
        expect(names).toEqual([...names].sort());
        expect(all[0]).toHaveProperty('setting');
        expect(all[0]).toHaveProperty('description');
    });
});

describe('Execution Engine GUC Integration Tests (SET, SHOW, current_setting, QueryProxy)', () => {
    let tempDir;
    let parseSql;
    let executeSql;
    let shutdown;
    let QueryProxy;

    async function query(sql, sess) {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, sess);
        const jsonStr = raw.endsWith('\0') ? raw.slice(0, -1) : raw;
        return JSON.parse(jsonStr);
    }

    function execProxy(sql, sess) {
        return new Promise((resolve, reject) => {
            QueryProxy.execute(sql, sess, (err, res) => (err ? reject(err) : resolve(res)));
        });
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-guc-'));
        process.env.DATA_DIR = tempDir;

        parseSql = (await import('../parser/index.js')).default;
        const execMod = await import('../execution-engine/index.js');
        executeSql = execMod.default;
        shutdown = execMod.shutdown;
        QueryProxy = (await import('../networking/pgwire/QueryProxy.js')).QueryProxy;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    test('SET and SHOW round-trip with per-session isolation', async () => {
        const sessionA = { transaction: null };
        const sessionB = { transaction: null };

        await query("SET application_name = 'app-alpha';", sessionA);
        await query('SET extra_float_digits TO 2;', sessionA);
        await query('SET SESSION standard_conforming_strings = off;', sessionA);
        await query('SET LOCAL statement_timeout = 1500;', sessionA);
        await query("SET TimeZone TO 'Europe/Madrid';", sessionA);
        await query('SET DateStyle = Postgres, DMY;', sessionA);
        await query('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', sessionA);

        expect((await query('SHOW application_name;', sessionA)).rows).toEqual([['app-alpha']]);
        expect((await query('SHOW extra_float_digits;', sessionA)).rows).toEqual([['2']]);
        expect((await query('SHOW standard_conforming_strings;', sessionA)).rows).toEqual([['off']]);
        expect((await query('SHOW statement_timeout;', sessionA)).rows).toEqual([['1500']]);
        expect((await query('SHOW TimeZone;', sessionA)).rows).toEqual([['Europe/Madrid']]);
        expect((await query('SHOW TIME ZONE;', sessionA)).rows).toEqual([['Europe/Madrid']]);
        expect((await query('SHOW DateStyle;', sessionA)).rows).toEqual([['Postgres, DMY']]);
        expect((await query('SHOW TRANSACTION ISOLATION LEVEL;', sessionA)).rows).toEqual([['serializable']]);

        // Session B remains at defaults
        expect((await query('SHOW application_name;', sessionB)).rows).toEqual([['']]);
        expect((await query('SHOW extra_float_digits;', sessionB)).rows).toEqual([['0']]);
        expect((await query('SHOW standard_conforming_strings;', sessionB)).rows).toEqual([['on']]);
        expect((await query('SHOW TRANSACTION ISOLATION LEVEL;', sessionB)).rows).toEqual([['read committed']]);

        // SET ... TO DEFAULT resets back to default
        await query('SET extra_float_digits TO DEFAULT;', sessionA);
        await query('SET TIME ZONE DEFAULT;', sessionA);
        expect((await query('SHOW extra_float_digits;', sessionA)).rows).toEqual([['0']]);
        expect((await query('SHOW timezone;', sessionA)).rows).toEqual([['UTC']]);
    });

    test('SHOW ALL returns all parameters with name, setting, description', async () => {
        const session = { transaction: null };
        const res = await query('SHOW ALL;', session);
        expect(res.column_names).toEqual(['name', 'setting', 'description']);
        expect(res.column_types).toEqual(['TEXT', 'TEXT', 'TEXT']);
        const byName = new Map(res.rows.map(([name, setting]) => [name, setting]));
        expect(byName.get('search_path')).toBe('public');
        expect(byName.get('client_encoding')).toBe('UTF8');
        expect(byName.get('server_version')).toBe('15.0');
        expect(byName.get('transaction_isolation')).toBe('read committed');
    });

    test('current_setting(name) and current_setting(name, missing_ok) work in SELECT and WHERE', async () => {
        const session = { transaction: null };
        await query("SET application_name = 'guc-app';", session);

        const r1 = await query("SELECT current_setting('application_name') AS app;", session);
        expect(r1.rows).toEqual([['guc-app']]);
        expect(r1.column_types).toEqual(['TEXT']);

        const r2 = await query("SELECT current_setting('TimeZone');", session);
        expect(r2.rows).toEqual([['UTC']]);

        const r3 = await query("SELECT current_setting('unknown.custom_guc', true);", session);
        expect(r3.rows).toEqual([[null]]);

        const rNull = await query('SELECT current_setting(NULL);', session);
        expect(rNull.rows).toEqual([[null]]);

        await expect(query("SELECT current_setting('unknown.custom_guc');", session)).rejects.toThrow(/unrecognized configuration parameter/);
        await expect(query("SELECT current_setting('unknown.custom_guc', false);", session)).rejects.toThrow(/unrecognized configuration parameter/);
        await expect(query("SELECT current_setting('search_path', 'not_a_bool');", session)).rejects.toThrow(/BOOLEAN/i);

        // Inside table query (SELECT + WHERE)
        await query('CREATE TABLE guc_items (id INT PRIMARY KEY, tag TEXT);', session);
        await query("INSERT INTO guc_items VALUES (1, 'guc-app'), (2, 'other');", session);
        const filtered = await query(
            "SELECT id, current_setting('application_name') AS app FROM guc_items WHERE tag = current_setting('application_name');",
            session
        );
        expect(filtered.rows).toEqual([[1, 'guc-app']]);
        await query('DROP TABLE guc_items;', session);
    });

    test('search_path keeps session.searchPath and session.settings synchronized', async () => {
        const session = { transaction: null };
        await query('CREATE SCHEMA guc_s1;', session);
        await query('SET search_path TO guc_s1, public;', session);
        expect(session.searchPath).toEqual(['guc_s1', 'public']);
        expect(session.settings.get('search_path')).toBe('guc_s1, public');
        expect((await query('SHOW search_path;', session)).rows).toEqual([['guc_s1, public']]);
        expect((await query("SELECT current_setting('search_path');", session)).rows).toEqual([['guc_s1, public']]);

        await query('SET search_path TO DEFAULT;', session);
        expect(session.searchPath).toEqual(['public']);
        await query('DROP SCHEMA guc_s1;', session);
    });

    test('QueryProxy executes real SET/SHOW without mocks and returns ValidationError for invalid GUCs', async () => {
        const session = { transaction: null };

        const setRes = await execProxy('SET extra_float_digits = -3;', session);
        expect(setRes).toEqual({ status: 'ok', command: 'SET' });

        const showRes = await execProxy('SHOW extra_float_digits;', session);
        expect(showRes.command).toBe('SHOW');
        expect(showRes.rows).toEqual([['-3']]);

        const curRes = await execProxy("SELECT current_setting('extra_float_digits');", session);
        expect(curRes.rows).toEqual([['-3']]);

        await expect(execProxy('SET unknown_guc_param = 1;', session)).rejects.toMatchObject({
            code: '42704'
        });
        await expect(execProxy('SHOW unknown_guc_param;', session)).rejects.toMatchObject({
            code: '42704'
        });
        await expect(execProxy('SET extra_float_digits = 999;', session)).rejects.toMatchObject({
            code: '22023'
        });
    });

    test('SET LOCAL, ROLLBACK, unquoted timeout units, nested current_setting, and security bounds', async () => {
        const session = { transaction: null };

        // Unquoted timeout unit
        await query('SET statement_timeout = 5s;', session);
        expect((await query('SHOW statement_timeout;', session)).rows).toEqual([['5000']]);

        // Nested current_setting inside COALESCE / CASE
        await query("SET application_name = 'nested-app';", session);
        const nested = await query("SELECT COALESCE(current_setting('unknown.opt', true), current_setting('application_name'));", session);
        expect(nested.rows).toEqual([['nested-app']]);

        // SET LOCAL reverts on COMMIT
        await query('BEGIN;', session);
        await query("SET LOCAL application_name = 'tx-local';", session);
        expect((await query('SHOW application_name;', session)).rows).toEqual([['tx-local']]);
        await query('COMMIT;', session);
        expect((await query('SHOW application_name;', session)).rows).toEqual([['nested-app']]);

        // SET reverts on ROLLBACK
        await query('BEGIN;', session);
        await query("SET application_name = 'tx-rolled-back';", session);
        expect((await query('SHOW application_name;', session)).rows).toEqual([['tx-rolled-back']]);
        await query('ROLLBACK;', session);
        expect((await query('SHOW application_name;', session)).rows).toEqual([['nested-app']]);

        // Security bounds: session_authorization is read-only; application_name length is capped
        await expect(query("SET session_authorization = 'attacker';", session)).rejects.toThrow(/cannot be changed/);
        await expect(query(`SET application_name = '${'a'.repeat(100)}';`, session)).rejects.toThrow(/maximum length/);
    });
});
