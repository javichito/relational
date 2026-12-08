import { jest } from '@jest/globals';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
    Wal,
    WAL_RECORD_TX_BEGIN,
    WAL_RECORD_TX_DATA,
    WAL_RECORD_TX_COMMIT
} from '../storage/lsm/Wal.js';
import { UnifiedWal } from '../storage/lsm/UnifiedWal.js';
import { WalArchive } from '../storage/lsm/WalArchive.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { CorruptionError, WAL_HEADER_SIZE } from '../storage/lsm/FormatVersion.js';
import { TransactionManager, TX_EPOCH_FILENAME } from '../execution-engine/TransactionManager.js';
import { ReplicationManager } from '../storage/replication/ReplicationManager.js';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { compileSafeRegex, MAX_REGEX_PATTERN_LENGTH } from '../execution-engine/SafeRegex.js';
import evaluateExpression, {
    evaluateExpressionAsync,
    MAX_EXPRESSION_DEPTH
} from '../execution-engine/evaluateExpression.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { Catalog } from '../catalog/Catalog.js';
import { parseWalArchiveTimeoutMs, DEFAULT_WAL_ARCHIVE_TIMEOUT_MS } from '../utils/config.js';
import parseSql, { TOKEN_TYPES } from '../parser/index.js';
import { MAX_PARSER_DEPTH } from '../parser/parser.js';

/**
 * Allocate an isolated temporary directory for each test case.
 * @param {string} prefix - Directory name prefix
 * @returns {Promise<string>}
 */
async function makeTmpDir(prefix = 'rel-hardening-') {
    return fs.mkdtemp(path.join(os.tmpdir(), prefix));
}

describe('Production Blockers #303: Chunked WAL, Fail-Closed Metadata, Lock-Free Archiving, ReDoS & Depth Limits', () => {
    jest.setTimeout(30_000);

    const tempDirs = [];

    afterEach(async () => {
        while (tempDirs.length > 0) {
            const dir = tempDirs.pop();
            await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
        }
    });

    /**
     * Track a temp directory for guaranteed cleanup in `afterEach`.
     * @param {string} prefix - Directory prefix
     * @returns {Promise<string>}
     */
    async function createTrackedDir(prefix) {
        const dir = await makeTmpDir(prefix);
        tempDirs.push(dir);
        return dir;
    }

    describe('1. Chunked WAL Framing, Writer Bounds & Linear Replay', () => {
        test('appendBatch and appendMultiLSMBatch frame large batches as TX_BEGIN/TX_DATA/TX_COMMIT and replay atomically', async () => {
            const dir = await createTrackedDir('rel-chunked-wal-');
            const wal = new Wal(dir, 'chunked.log', { maxChunkBytes: 2048, syncWrites: false });
            await wal.open();

            try {
                const singleEntries = [];
                for (let i = 0; i < 60; i++) {
                    singleEntries.push({ type: 'put', key: `single:${String(i).padStart(4, '0')}`, value: 'x'.repeat(120) });
                }
                await wal.appendBatch(singleEntries);

                const multiBatches = new Map([
                    ['primary', Array.from({ length: 40 }, (_, i) => ({ type: 'put', key: `row:${i}`, value: `val-${i}-${'y'.repeat(140)}` }))],
                    ['idx:public.items_tag', Array.from({ length: 40 }, (_, i) => ({ type: i % 5 === 0 ? 'del' : 'put', key: `idx:${i}`, value: i }))]
                ]);
                await wal.appendMultiLSMBatch(multiBatches);
            } finally {
                await wal.close();
            }

            const raw = await fs.readFile(path.join(dir, 'chunked.log'));
            expect(raw.readUInt8(WAL_HEADER_SIZE)).toBe(WAL_RECORD_TX_BEGIN);
            let sawData = false;
            let sawCommit = false;
            for (let i = WAL_HEADER_SIZE; i < raw.length; i++) {
                if (raw[i] === WAL_RECORD_TX_DATA) sawData = true;
                if (raw[i] === WAL_RECORD_TX_COMMIT) sawCommit = true;
            }
            expect(sawData).toBe(true);
            expect(sawCommit).toBe(true);

            const replayWal = new Wal(dir, 'chunked.log', { maxChunkBytes: 2048, syncWrites: false });
            const replayedSingle = [];
            const replayedMulti = [];
            const recordCount = await replayWal.replay(
                (entry) => replayedSingle.push(entry),
                (lsmName, entry) => replayedMulti.push({ lsmName, entry })
            );

            expect(recordCount).toBe(2);
            expect(replayedSingle).toHaveLength(60);
            expect(replayedMulti).toHaveLength(80);
            expect(replayedSingle[0].key).toBe('single:0000');
            expect(replayedMulti[0].lsmName).toBe('primary');
            expect(replayedMulti[40].lsmName).toBe('idx:public.items_tag');
        });

        test('incomplete chunked transaction missing TX_COMMIT rolls back atomically on replay', async () => {
            const dir = await createTrackedDir('rel-chunk-trunc-');
            const wal = new Wal(dir, 'trunc.log', { maxChunkBytes: 1024, syncWrites: false });
            await wal.open();

            try {
                await wal.appendBatch([{ type: 'put', key: 'committed', value: 'ok' }]);
                const bigEntries = Array.from({ length: 20 }, (_, i) => ({
                    type: 'put',
                    key: `uncommitted:${i}`,
                    value: 'z'.repeat(180)
                }));
                await wal.appendBatch(bigEntries);
            } finally {
                await wal.close();
            }

            // Chop off the trailing TX_COMMIT record (17 bytes) + a partial chunk byte
            const filePath = path.join(dir, 'trunc.log');
            const stat = await fs.stat(filePath);
            await fs.truncate(filePath, stat.size - 20);

            const replayWal = new Wal(dir, 'trunc.log', { maxChunkBytes: 1024 });
            const seen = [];
            const count = await replayWal.replay((e) => seen.push(e));
            expect(count).toBe(1);
            expect(seen).toEqual([{ type: 'put', key: 'committed', value: 'ok' }]);
        });

        test('mid-log corruption between chunked records fails closed with CorruptionError', async () => {
            const dir = await createTrackedDir('rel-chunk-corrupt-');
            const wal = new Wal(dir, 'corrupt.log', { maxChunkBytes: 1024, syncWrites: false });
            await wal.open();

            try {
                await wal.appendBatch(Array.from({ length: 15 }, (_, i) => ({
                    type: 'put',
                    key: `first:${i}`,
                    value: 'a'.repeat(150)
                })));
                await wal.appendBatch([{ type: 'put', key: 'after', value: 'trailing-valid' }]);
            } finally {
                await wal.close();
            }

            const filePath = path.join(dir, 'corrupt.log');
            const buf = await fs.readFile(filePath);
            // Corrupt a byte inside the first chunked tx while leaving the trailing record valid
            buf[WAL_HEADER_SIZE + 5] ^= 0xff;
            await fs.writeFile(filePath, buf);

            const replayWal = new Wal(dir, 'corrupt.log', { maxChunkBytes: 1024 });
            await expect(replayWal.replay(() => {})).rejects.toThrow(CorruptionError);
        });

        test('writer-side entry bounds reject oversized values before writing and large replay stays fast (O(N))', async () => {
            const dir = await createTrackedDir('rel-wal-bounds-');
            const wal = new Wal(dir, 'bounds.log', { maxChunkBytes: 4096, syncWrites: false });
            await wal.open();

            try {
                await expect(wal.appendBatch([
                    { type: 'put', key: 'huge', value: 'x'.repeat(65 * 1024 * 1024) }
                ])).rejects.toThrow(RangeError);
                expect(wal.sizeBytes).toBe(0);

                // Verify single-record buffer > 1 MB replays without O(N^2) slowdown
                const largePayload = 'm'.repeat(3 * 1024 * 1024);
                await wal.appendMultiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: 'big1', value: largePayload }]]
                ]));
            } finally {
                await wal.close();
            }

            const replayWal = new Wal(dir, 'bounds.log', { syncWrites: false });
            const startMs = Date.now();
            const entries = [];
            await replayWal.replay(
                () => {},
                (_lsm, e) => entries.push(e)
            );
            const elapsedMs = Date.now() - startMs;
            expect(entries).toHaveLength(1);
            expect(entries[0].value.length).toBe(3 * 1024 * 1024);
            expect(elapsedMs).toBeLessThan(2000);
        });
    });

    describe('2. Fail-Closed Metadata Handling (TX_EPOCH, REPL_SLOTS, UnifiedWal)', () => {
        test('TransactionManager fails closed on corrupt/truncated TX_EPOCH and honors valid legacy un-checksummed TX_EPOCH', async () => {
            const dir = await createTrackedDir('rel-epoch-');
            const tm = new TransactionManager(dir);
            await tm.open();
            const ts = await tm.allocateCommitTs();
            await tm.close();
            expect(ts).toBeGreaterThan(0);

            // Corrupt JSON
            const epochPath = path.join(dir, TX_EPOCH_FILENAME);
            const original = await fs.readFile(epochPath, 'utf8');
            const parsed = JSON.parse(original);
            expect(typeof parsed.crc32).toBe('number');

            await fs.writeFile(epochPath, '{not valid json', 'utf8');
            await expect(new TransactionManager(dir).open()).rejects.toThrow(CorruptionError);

            // Tampered CRC32
            await fs.writeFile(epochPath, JSON.stringify({ ...parsed, ceiling: parsed.ceiling + 5 }), 'utf8');
            await expect(new TransactionManager(dir).open()).rejects.toThrow(CorruptionError);

            // Empty file
            await fs.writeFile(epochPath, '   \n', 'utf8');
            await expect(new TransactionManager(dir).open()).rejects.toThrow(CorruptionError);

            // Legacy un-checksummed valid file still opens cleanly
            await fs.writeFile(epochPath, JSON.stringify({ ceiling: 2000, abortedCommitTs: [42] }), 'utf8');
            const legacyTm = new TransactionManager(dir);
            await legacyTm.open();
            expect(legacyTm.lastCommittedTs).toBe(2000);
            expect(legacyTm.isCommitAborted(42)).toBe(true);
        });

        test('ReplicationManager fails closed on corrupt REPL_SLOTS.json and reloads valid slots cleanly', async () => {
            const dir = await createTrackedDir('rel-slots-');
            const dbm = { getCatalogEditCount: () => 0 };
            const rm = new ReplicationManager({ databaseManager: dbm, rootDataDir: dir });
            await rm.open();
            await rm.createReplicationSlot('standby_a', { immediatelyReserve: false });
            await rm.close();

            const slotsPath = rm.slotsPath;
            const raw = JSON.parse(await fs.readFile(slotsPath, 'utf8'));
            expect(typeof raw.crc32).toBe('number');

            // Corrupt JSON
            await fs.writeFile(slotsPath, 'corrupt-bytes', 'utf8');
            const rmCorrupt = new ReplicationManager({ databaseManager: dbm, rootDataDir: dir });
            await expect(rmCorrupt.open()).rejects.toThrow(CorruptionError);

            // Tamper slot list while keeping stale CRC
            await fs.writeFile(slotsPath, JSON.stringify({ slots: [], crc32: raw.crc32 }), 'utf8');
            const rmBadCrc = new ReplicationManager({ databaseManager: dbm, rootDataDir: dir });
            await expect(rmBadCrc.open()).rejects.toThrow(CorruptionError);

            // Valid JSON without crc32 (legacy format) loads cleanly
            await fs.writeFile(slotsPath, JSON.stringify({ slots: raw.slots }), 'utf8');
            const rmLegacy = new ReplicationManager({ databaseManager: dbm, rootDataDir: dir });
            await rmLegacy.open();
            expect(rmLegacy.slots.has('standby_a')).toBe(true);
            await rmLegacy.close();
        });

        test('UnifiedWal fails closed on unknown unregistered LSMs while allowing dropped indexes tracked by Catalog', async () => {
            const dir = await createTrackedDir('rel-unreg-lsm-');
            const primaryDir = path.join(dir, 'primary');
            await fs.mkdir(primaryDir, { recursive: true });

            const primaryLsm = new LSMTree(primaryDir, { externalWal: true });
            await primaryLsm.open();

            const uwal = new UnifiedWal(dir);
            uwal.register('primary', primaryLsm);
            await uwal.open();

            try {
                await uwal.wal.appendMultiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: 'row:public.t:1', value: { id: 1 } }]],
                    ['idx:public.mystery_idx', [{ type: 'put', key: 'k1', value: 'v1' }]]
                ]));
            } finally {
                await uwal.wal.close();
                await primaryLsm.close({ skipFlush: true });
            }

            // Reopen WITHOUT mystery_idx registered and WITHOUT dropped-index approval -> must fail closed
            const recoverLsm = new LSMTree(primaryDir, { externalWal: true });
            await recoverLsm.open();
            const failUwal = new UnifiedWal(dir);
            failUwal.register('primary', recoverLsm);
            try {
                await expect(failUwal.open()).rejects.toThrow(/unregistered LSM 'idx:public\.mystery_idx'/);
            } finally {
                await failUwal.wal.close().catch(() => {});
                await recoverLsm.close({ skipFlush: true });
            }

            // Now reopen with Catalog marking idx_dropped as legitimately dropped
            const cat = new Catalog(dir);
            await cat.open();
            await cat.createTable('public', 'items', [{ name: 'id', dataType: 'INTEGER', primaryKey: true }]);
            await cat.createIndex({ name: 'mystery_idx', tableName: 'items', schema: 'public', columns: ['id'], unique: false });
            await cat.dropIndex('mystery_idx', false, 'public');
            await cat.close();

            const catReopen = new Catalog(dir);
            await catReopen.open();
            const droppedSet = catReopen.getDroppedIndexLsms();
            expect(droppedSet.has('idx:public.mystery_idx')).toBe(true);

            const okLsm = new LSMTree(primaryDir, { externalWal: true });
            await okLsm.open();
            const okUwal = new UnifiedWal(dir, {
                isDroppedLsm: (name) => droppedSet.has(name)
            });
            okUwal.register('primary', okLsm);
            try {
                await expect(okUwal.open()).resolves.toBeUndefined();
                expect(await okLsm.get('row:public.t:1')).toEqual({ id: 1 });
            } finally {
                await okUwal.close();
                await okLsm.close({ skipFlush: true });
                await catReopen.close();
            }
        });
    });

    describe('3. Non-Blocking WAL Archiving, Error Backoff & WAL_ARCHIVE_TIMEOUT_MS', () => {
        test('parseWalArchiveTimeoutMs validates bounds and defaults', () => {
            expect(parseWalArchiveTimeoutMs(undefined)).toBe(DEFAULT_WAL_ARCHIVE_TIMEOUT_MS);
            expect(parseWalArchiveTimeoutMs('0')).toBe(0);
            expect(parseWalArchiveTimeoutMs('1500')).toBe(1500);
            expect(() => parseWalArchiveTimeoutMs('-1')).toThrow();
        });

        test('slow WAL_ARCHIVE_COMMAND does not block concurrent commits during checkpointAll and preserves both prefix and delta', async () => {
            const dir = await createTrackedDir('rel-nonblock-arch-');
            const archiveDir = path.join(dir, 'archive');
            const dataDir = path.join(dir, 'data');
            await fs.mkdir(dataDir, { recursive: true });

            const primaryLsm = new LSMTree(dataDir, { externalWal: true });
            await primaryLsm.open();

            const walArchive = new WalArchive(archiveDir, DEFAULT_DATABASE, {
                archiveCommand: 'sleep 0.5 && test -f %p'
            });
            await walArchive.open();

            const uwal = new UnifiedWal(dataDir, { walArchive });
            uwal.register('primary', primaryLsm);
            await uwal.open();

            try {
                await uwal.multiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: 'row:public.t:1', value: { v: 1 } }]]
                ]));

                const ckptPromise = uwal.checkpointAll();
                // Let Phase 1 & 2 flush and enter slow Phase 3B archive command
                await new Promise((r) => setTimeout(r, 80));

                const writeStart = Date.now();
                await uwal.multiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: 'row:public.t:2', value: { v: 2 } }]]
                ]));
                const concurrentWriteMs = Date.now() - writeStart;
                // Concurrent commit must NOT wait ~500ms for shell sleep
                expect(concurrentWriteMs).toBeLessThan(250);

                await ckptPromise;
                // Delta write must remain present in trimmed WAL (so WAL size > WAL_HEADER_SIZE)
                expect(uwal.wal.sizeBytes).toBeGreaterThan(WAL_HEADER_SIZE);
            } finally {
                // Simulate crash before next checkpoint: close WAL and LSM without flushing delta
                await uwal.wal.close();
                await primaryLsm.close({ skipFlush: true });
            }

            // Reopen and verify BOTH archived row 1 (from SSTable) and concurrent delta row 2 (from trimmed WAL) survive
            const recoverLsm = new LSMTree(dataDir, { externalWal: true });
            await recoverLsm.open();
            const recoverUwal = new UnifiedWal(dataDir);
            recoverUwal.register('primary', recoverLsm);
            await recoverUwal.open();

            try {
                expect(await recoverLsm.get('row:public.t:1')).toEqual({ v: 1 });
                expect(await recoverLsm.get('row:public.t:2')).toEqual({ v: 2 });
            } finally {
                await recoverUwal.close();
                await recoverLsm.close({ skipFlush: true });
            }
        });

        test('failed WAL_ARCHIVE_COMMAND backs off retries without crashing and periodic archiveTimeoutMs archives idle WAL segments', async () => {
            const dir = await createTrackedDir('rel-arch-timer-');
            const archiveDir = path.join(dir, 'archive');
            const dataDir = path.join(dir, 'data');
            await fs.mkdir(dataDir, { recursive: true });

            const primaryLsm = new LSMTree(dataDir, { externalWal: true });
            await primaryLsm.open();

            const badArchive = new WalArchive(archiveDir, DEFAULT_DATABASE, {
                archiveCommand: 'exit 1'
            });
            await badArchive.open();

            const uwal = new UnifiedWal(dataDir, {
                walArchive: badArchive,
                checkpointBackoffBaseMs: 200,
                checkpointBackoffMaxMs: 2000
            });
            uwal.register('primary', primaryLsm);
            await uwal.open();

            const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
            try {
                await uwal.multiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: 'k1', value: 'v1' }]]
                ]));
                await expect(uwal.triggerBackgroundCheckpoint()).resolves.toBeUndefined();
                expect(uwal._bgCheckpointConsecutiveFailures).toBe(1);
                // Immediate second trigger is suppressed by backoff
                expect(uwal.triggerBackgroundCheckpoint()).toBeNull();
                expect(uwal.wal.sizeBytes).toBeGreaterThan(WAL_HEADER_SIZE);
            } finally {
                errSpy.mockRestore();
                uwal.walArchive = null;
                await uwal.close();
                await primaryLsm.close({ skipFlush: true });
            }

            // Now verify periodic timer archives within archiveTimeoutMs even below byte threshold
            const dataDir2 = path.join(dir, 'data2');
            await fs.mkdir(dataDir2, { recursive: true });
            const lsm2 = new LSMTree(dataDir2, { externalWal: true });
            await lsm2.open();
            const archiveDir2 = path.join(dir, 'archive2');
            const goodArchive = new WalArchive(archiveDir2, DEFAULT_DATABASE);
            await goodArchive.open();

            const uwal2 = new UnifiedWal(dataDir2, {
                walArchive: goodArchive,
                archiveTimeoutMs: 60
            });
            uwal2.register('primary', lsm2);
            await uwal2.open();

            try {
                await uwal2.multiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: 'periodic', value: 'yes' }]]
                ]));

                const deadline = Date.now() + 2000;
                while (Date.now() < deadline && uwal2.checkpointCount === 0) {
                    await new Promise((r) => setTimeout(r, 30));
                }
                expect(uwal2.checkpointCount).toBeGreaterThanOrEqual(1);
                const segs = await WalArchive.readIndex(archiveDir2, DEFAULT_DATABASE);
                expect(segs.length).toBeGreaterThanOrEqual(1);
            } finally {
                await uwal2.close();
                await lsm2.close({ skipFlush: true });
            }
        });
    });

    describe('4. Linear-Time SafeRegex & Parser/Binder/Evaluator Recursion Depth Limits', () => {
        test('ReDoS bypass patterns execute in linear time (<50ms on 5000+ chars)', () => {
            const input = `${'a'.repeat(5000)}!`;
            const evilPatterns = [
                '(a|aa)+$',
                '(a+)+$',
                '((a+))+$',
                '(a{1,2})+$',
                '([a-z]|[a-z])+$',
                '^(a|a?)+b$'
            ];

            for (const pattern of evilPatterns) {
                const start = performance.now();
                const re = compileSafeRegex(pattern, false);
                const matched = re.test(input);
                const elapsedMs = performance.now() - start;
                expect(matched).toBe(false);
                expect(elapsedMs).toBeLessThan(50);
            }
        });

        test('SafeRegex preserves SQL/POSIX matching semantics and rejects invalid/unsupported patterns with 2201B', () => {
            expect(compileSafeRegex('^(users|events)$', false).test('users')).toBe(true);
            expect(compileSafeRegex('^(users|events)$', false).test('USERS')).toBe(false);
            expect(compileSafeRegex('^(users|events)$', true).test('USERS')).toBe(true);
            expect(compileSafeRegex('^[^a-z]+$', true).test('ABC')).toBe(false);
            expect(compileSafeRegex('^[[:digit:]]+-[[:alpha:]]+$', false).test('42-foo')).toBe(true);
            expect(compileSafeRegex('\\bfoo\\b', false).test('bar foo baz')).toBe(true);
            expect(compileSafeRegex('\\bfoo\\b', false).test('barfoobar')).toBe(false);
            expect(compileSafeRegex('a{2,4}', false).test('aaa')).toBe(true);
            expect(compileSafeRegex('a.+?b', false).test('axxxb')).toBe(true);

            for (const bad of [
                'a'.repeat(MAX_REGEX_PATTERN_LENGTH + 1),
                '(a)\\1',
                '(?=foo)bar',
                '(?!foo)bar',
                '(a+)**',
                '[z-a]',
                '[abc',
                '(abc',
                'a{5,2}',
                'a{1001}'
            ]) {
                let thrown = null;
                try {
                    compileSafeRegex(bad, false);
                } catch (err) {
                    thrown = err;
                }
                expect(thrown).not.toBeNull();
                expect(thrown.sqlState).toBe('2201B');
            }
        });

        test('Parser, ExpressionBinder, evaluateExpression, and evaluateExpressionAsync reject deep nesting with SQLSTATE 54001', async () => {
            const dbDir = await createTrackedDir('rel-depth-db-');
            const dbm = new DatabaseManager(dbDir, { walCheckpointIntervalMs: 0 });
            await dbm.open();
            const ctx = dbm.getDatabase(DEFAULT_DATABASE);

            try {
                // 1. Parser paren nesting depth (> MAX_PARSER_DEPTH)
                const openParens = '('.repeat(MAX_PARSER_DEPTH + 20);
                const closeParens = ')'.repeat(MAX_PARSER_DEPTH + 20);
                expect(() => parseSql(`SELECT ${openParens}1${closeParens}`)).toThrow();
                try {
                    parseSql(`SELECT ${openParens}1${closeParens}`);
                } catch (err) {
                    expect(err.sqlState).toBe('54001');
                }

                // 2. Parser unary '-' and 'NOT' chains (> MAX_PARSER_DEPTH)
                const manyMinus = '- '.repeat(MAX_PARSER_DEPTH + 10) + '1';
                try {
                    parseSql(`SELECT ${manyMinus}`);
                    throw new Error('Expected depth failure for unary minus chain');
                } catch (err) {
                    expect(err.sqlState).toBe('54001');
                }

                const manyNot = 'NOT '.repeat(MAX_PARSER_DEPTH + 10) + 'true';
                try {
                    parseSql(`SELECT ${manyNot}`);
                    throw new Error('Expected depth failure for NOT chain');
                } catch (err) {
                    expect(err.sqlState).toBe('54001');
                }

                // 3. Flat chained '+' within parser (left-deep binary AST) exceeds ExpressionBinder depth (> MAX_EXPRESSION_DEPTH)
                const longAddSql = `SELECT ${Array.from({ length: MAX_EXPRESSION_DEPTH + 20 }, () => '1').join(' + ')}`;
                const ast = parseSql(longAddSql);
                const binder = new Binder(ctx.catalog);
                try {
                    binder.bind(ast);
                    throw new Error('Expected binder depth failure');
                } catch (err) {
                    expect(err.sqlState).toBe('54001');
                }

                // 4. Direct evaluateExpression and evaluateExpressionAsync depth checks
                let deepNode = { type: 'LITERAL', value: 1 };
                for (let i = 0; i <= MAX_EXPRESSION_DEPTH + 5; i++) {
                    deepNode = {
                        type: 'BINARY_EXPRESSION',
                        operator: TOKEN_TYPES.PLUS,
                        left: deepNode,
                        right: { type: 'LITERAL', value: 1 }
                    };
                }
                try {
                    evaluateExpression([], deepNode, {}, []);
                    throw new Error('Expected sync evaluator depth failure');
                } catch (err) {
                    expect(err.sqlState).toBe('54001');
                }

                await expect(
                    evaluateExpressionAsync([], deepNode, {}, [], [], null, async () => [])
                ).rejects.toMatchObject({ sqlState: '54001' });
            } finally {
                await dbm.closeAll();
            }
        });
    });
});
