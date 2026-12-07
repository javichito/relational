import os from 'node:os';
import path from 'node:path';
import {
    RealEnv,
    defaultRealEnv,
    SimEnv,
    SimRng,
    parseSeed,
    SimScheduler,
    SimFS
} from '../utils/env/index.js';

/**
 * Drive `scheduler` ticks until `promise` settles so simulated async I/O resolves without real wall-clock waits.
 * @template T
 * @param {SimScheduler} scheduler
 * @param {Promise<T>} promise
 * @returns {Promise<T>}
 */
async function driveUntil(scheduler, promise) {
    let settled = false;
    let value;
    let failure;
    let hasError = false;

    promise.then(
        (res) => {
            settled = true;
            value = res;
        },
        (err) => {
            settled = true;
            hasError = true;
            failure = err;
        }
    );

    let guard = 0;
    while (!settled) {
        if (guard++ > 50000) {
            throw new Error('driveUntil exceeded 50000 ticks without settling');
        }
        const ran = await scheduler.tick();
        if (!ran && !settled) {
            await Promise.resolve();
            if (!settled && scheduler.pendingCount() === 0) {
                throw new Error('Simulation stalled: promise remained pending with empty scheduler');
            }
        }
    }

    if (hasError) {
        throw failure;
    }
    return value;
}

/**
 * Sync a simulated directory handle to model `fsyncDirectory()`.
 * @param {SimFS} simFs
 * @param {SimScheduler} scheduler
 * @param {string} dirPath
 */
async function simFsyncDir(simFs, scheduler, dirPath) {
    const dirHandle = await driveUntil(scheduler, simFs.open(dirPath, 'r'));
    try {
        await driveUntil(scheduler, dirHandle.sync());
    } finally {
        await driveUntil(scheduler, dirHandle.close());
    }
}

describe('DST Kernel: SimRng', () => {
    test('parseSeed normalizes bigint, safe integer, decimal string, and hex string identically', () => {
        expect(parseSeed(42)).toBe(42n);
        expect(parseSeed(42n)).toBe(42n);
        expect(parseSeed('42')).toBe(42n);
        expect(parseSeed('0x2a')).toBe(42n);
        expect(parseSeed(' 0x9f3a1c2b84e10d77 ')).toBe(0x9f3a1c2b84e10d77n);
        expect(parseSeed(-1)).toBe(0xffffffffffffffffn);

        expect(() => parseSeed('not-a-seed')).toThrow(TypeError);
        expect(() => parseSeed(1.5)).toThrow(TypeError);
        expect(() => parseSeed(null)).toThrow(TypeError);
    });

    test('produces identical sequences for identical seeds and diverges for different seeds', () => {
        const a = new SimRng('0x9f3a1c2b84e10d77');
        const b = new SimRng(0x9f3a1c2b84e10d77n);
        const c = new SimRng('0x9f3a1c2b84e10d78');

        const seqA = Array.from({ length: 16 }, () => a.nextUint64());
        const seqB = Array.from({ length: 16 }, () => b.nextUint64());
        const seqC = Array.from({ length: 16 }, () => c.nextUint64());

        expect(seqA).toEqual(seqB);
        expect(seqA).not.toEqual(seqC);
        expect(a.stateHash()).toBe(b.stateHash());
        expect(a.stateHash()).not.toBe(c.stateHash());

        // Zero seed must still produce non-degenerate sequence.
        const zeroRng = new SimRng(0);
        const zeroSeq = Array.from({ length: 5 }, () => zeroRng.nextUint64());
        expect(new Set(zeroSeq).size).toBeGreaterThan(1);
    });

    test('nextInt, randomUUID, buggify, shuffle, and fork behave deterministically', () => {
        const r1 = new SimRng(123456, { buggifyEnabled: false });
        const r2 = new SimRng(123456, { buggifyEnabled: true });

        for (let i = 0; i < 100; i++) {
            const val = r1.nextInt(-5, 7);
            expect(Number.isInteger(val)).toBe(true);
            expect(val).toBeGreaterThanOrEqual(-5);
            expect(val).toBeLessThanOrEqual(7);
            expect(r1.buggify(1)).toBe(false);
        }
        expect(r2.buggify(1)).toBe(true);

        const uuid1 = r1.randomUUID();
        expect(uuid1).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);

        const arr1 = [1, 2, 3, 4, 5, 6, 7, 8];
        const arr2 = [1, 2, 3, 4, 5, 6, 7, 8];
        new SimRng(99).shuffle(arr1);
        new SimRng(99).shuffle(arr2);
        expect(arr1).toEqual(arr2);

        // Fork isolation: consuming extra values on child A does not shift child B.
        const p1 = new SimRng(777);
        const p2 = new SimRng(777);
        const a1 = p1.fork('fs');
        const b1 = p1.fork('net');
        const a2 = p2.fork('fs');
        const b2 = p2.fork('net');
        for (let i = 0; i < 25; i++) {
            a1.nextUint64();
        }
        expect(b1.nextUint64()).toBe(b2.nextUint64());
        expect(a2.nextUint64()).not.toBe(b2.nextUint64());
    });
});

describe('DST Kernel: SimScheduler', () => {
    test('executes setTimeout and setImmediate in virtual time order and supports clearTimeout', async () => {
        const rng = new SimRng(1);
        const scheduler = new SimScheduler(rng, { startTimeMs: 1_000_000 });
        const log = [];

        expect(scheduler.now()).toBe(1_000_000);
        expect(scheduler.hrtimeMs()).toBe(0);

        scheduler.setTimeout(() => log.push(`t30@${scheduler.now()}`), 30);
        const cancelledId = scheduler.setTimeout(() => log.push('cancelled'), 20);
        scheduler.clearTimeout(cancelledId);
        scheduler.setTimeout(() => log.push(`t10@${scheduler.now()}`), 10);
        scheduler.setImmediate(() => log.push(`imm@${scheduler.now()}`));

        const steps = await scheduler.runUntilIdle();
        expect(steps).toBe(3);
        expect(log).toEqual([
            'imm@1000000',
            't10@1000010',
            't30@1000030'
        ]);
        expect(scheduler.hrtimeMs()).toBe(30);
    });

    test('supports setInterval, clearInterval, sleep, advanceBy, and cancelAll', async () => {
        const rng = new SimRng(2);
        const scheduler = new SimScheduler(rng, { startTimeMs: 5000 });
        const ticks = [];

        const intervalId = scheduler.setInterval(() => {
            ticks.push(scheduler.now());
            if (ticks.length >= 3) {
                scheduler.clearInterval(intervalId);
            }
        }, 25);

        let wokeUpAt = null;
        const sleeper = scheduler.sleep(60).then(() => {
            wokeUpAt = scheduler.now();
        });

        await scheduler.advanceBy(55);
        expect(ticks).toEqual([5025, 5050]);
        expect(wokeUpAt).toBeNull();
        expect(scheduler.now()).toBe(5055);

        await scheduler.runUntilIdle();
        await sleeper;
        expect(ticks).toEqual([5025, 5050, 5075]);
        expect(wokeUpAt).toBe(5060);

        // cancelAll stops future callbacks from running.
        let firedAfterCancel = false;
        scheduler.setTimeout(() => {
            firedAfterCancel = true;
        }, 100);
        scheduler.cancelAll();
        expect(scheduler.pendingCount()).toBe(0);
        await scheduler.runUntilIdle();
        expect(firedAfterCancel).toBe(false);
    });

    test('maxSteps guard catches infinite interval loops', async () => {
        const scheduler = new SimScheduler(new SimRng(3));
        scheduler.setInterval(() => {}, 1);
        await expect(scheduler.runUntilIdle({ maxSteps: 20 })).rejects.toThrow(/maxSteps/);
    });
});

describe('DST Kernel: SimFS POSIX semantics & crash consistency', () => {
    test('supports CRUD, directory ops, streams, and POSIX error codes', async () => {
        const rng = new SimRng(10);
        const scheduler = new SimScheduler(rng);
        const simFs = new SimFS(scheduler, rng.fork('fs'));

        await expect(driveUntil(scheduler, simFs.mkdir('/a/b'))).rejects.toMatchObject({ code: 'ENOENT' });
        await driveUntil(scheduler, simFs.mkdir('/a/b', { recursive: true }));
        await expect(driveUntil(scheduler, simFs.mkdir('/a/b'))).rejects.toMatchObject({ code: 'EEXIST' });

        await driveUntil(scheduler, simFs.writeFile('/a/b/hello.txt', 'hello'));
        const content = await driveUntil(scheduler, simFs.readFile('/a/b/hello.txt', 'utf8'));
        expect(content).toBe('hello');

        const stat = await driveUntil(scheduler, simFs.stat('/a/b/hello.txt'));
        expect(stat.isFile()).toBe(true);
        expect(stat.isDirectory()).toBe(false);
        expect(stat.size).toBe(5);

        const handle = await driveUntil(scheduler, simFs.open('/a/b/hello.txt', 'r+'));
        await driveUntil(scheduler, handle.write(' world', 5));
        await driveUntil(scheduler, handle.truncate(8));
        expect(await driveUntil(scheduler, handle.readFile('utf8'))).toBe('hello wo');
        await driveUntil(scheduler, handle.close());
        await expect(driveUntil(scheduler, handle.read(Buffer.alloc(4)))).rejects.toMatchObject({ code: 'EBADF' });

        // Exclusive create & EISDIR / ENOTDIR checks
        await expect(driveUntil(scheduler, simFs.open('/a/b/hello.txt', 'wx'))).rejects.toMatchObject({ code: 'EEXIST' });
        await expect(driveUntil(scheduler, simFs.open('/a/b', 'w'))).rejects.toMatchObject({ code: 'EISDIR' });
        await expect(driveUntil(scheduler, simFs.readdir('/a/b/hello.txt'))).rejects.toMatchObject({ code: 'ENOTDIR' });
        await expect(driveUntil(scheduler, simFs.unlink('/a/b'))).rejects.toMatchObject({ code: 'EISDIR' });

        const tmpDir = await driveUntil(scheduler, simFs.mkdtemp('/a/tmp-'));
        expect(await driveUntil(scheduler, simFs.realpath(tmpDir))).toBe(tmpDir);
        const entries = await driveUntil(scheduler, simFs.readdir('/a', { withFileTypes: true }));
        expect(entries.map((e) => e.name)).toEqual(['b', path.posix.basename(tmpDir)]);
        expect(entries.every((e) => e.isDirectory())).toBe(true);

        // Stream read/write
        const ws = simFs.createWriteStream('/a/stream.bin');
        const streamDone = new Promise((resolve, reject) => {
            ws.on('finish', resolve);
            ws.on('error', reject);
        });
        ws.write('part1-');
        ws.end('part2');
        await driveUntil(scheduler, streamDone);
        expect(await driveUntil(scheduler, simFs.readFile('/a/stream.bin', 'utf8'))).toBe('part1-part2');

        await expect(driveUntil(scheduler, simFs.rm('/a', { recursive: false }))).rejects.toMatchObject({ code: 'EISDIR' });
        await driveUntil(scheduler, simFs.rm('/a', { recursive: true }));
        await expect(driveUntil(scheduler, simFs.stat('/a'))).rejects.toMatchObject({ code: 'ENOENT' });
    });

    test('discards un-fsynced writes and renames on crash, preserves fsynced state, and closes open handles', async () => {
        const rng = new SimRng(20);
        const scheduler = new SimScheduler(rng);
        const simFs = new SimFS(scheduler, rng.fork('fs'));

        await driveUntil(scheduler, simFs.mkdir('/db'));
        await simFsyncDir(simFs, scheduler, '/');

        // 1. Write + sync file + sync dir -> durable across crash
        const h1 = await driveUntil(scheduler, simFs.open('/db/durable.dat', 'w+'));
        await driveUntil(scheduler, h1.write('COMMITTED'));
        await driveUntil(scheduler, h1.sync());
        await driveUntil(scheduler, h1.close());
        await simFsyncDir(simFs, scheduler, '/db');

        // 2. Write without file sync -> lost on crash
        const h2 = await driveUntil(scheduler, simFs.open('/db/durable.dat', 'r+'));
        await driveUntil(scheduler, h2.write('UNSYNCED!', 0));

        // 3. New file + rename without directory sync -> lost on crash
        const h3 = await driveUntil(scheduler, simFs.open('/db/manifest.tmp', 'w'));
        await driveUntil(scheduler, h3.write('v2'));
        await driveUntil(scheduler, h3.sync());
        await driveUntil(scheduler, h3.close());
        await driveUntil(scheduler, simFs.rename('/db/manifest.tmp', '/db/MANIFEST'));

        expect(simFs.openHandleCount()).toBe(1);
        simFs.crash();
        expect(simFs.openHandleCount()).toBe(0);
        await expect(driveUntil(scheduler, h2.read(Buffer.alloc(4)))).rejects.toMatchObject({ code: 'EBADF' });

        expect(await driveUntil(scheduler, simFs.readFile('/db/durable.dat', 'utf8'))).toBe('COMMITTED');
        await expect(driveUntil(scheduler, simFs.stat('/db/MANIFEST'))).rejects.toMatchObject({ code: 'ENOENT' });

        // 4. Rename + fsyncDirectory survives crash
        const h4 = await driveUntil(scheduler, simFs.open('/db/manifest.tmp', 'w'));
        await driveUntil(scheduler, h4.write('v2-durable'));
        await driveUntil(scheduler, h4.sync());
        await driveUntil(scheduler, h4.close());
        await driveUntil(scheduler, simFs.rename('/db/manifest.tmp', '/db/MANIFEST'));
        await simFsyncDir(simFs, scheduler, '/db');

        simFs.crash();
        expect(await driveUntil(scheduler, simFs.readFile('/db/MANIFEST', 'utf8'))).toBe('v2-durable');
    });

    test('injects short writes, EIO, ENOSPC, torn writes on crash, and bitrot deterministically', async () => {
        const rng = new SimRng(30);
        const scheduler = new SimScheduler(rng);
        const simFs = new SimFS(scheduler, rng.fork('fs'), {
            faultConfig: { shortWriteProb: 1 }
        });

        await driveUntil(scheduler, simFs.mkdir('/faults'));
        await simFsyncDir(simFs, scheduler, '/');
        await simFsyncDir(simFs, scheduler, '/faults');

        // Loop across short writes just as VersionSet.writeAll() does.
        const payload = Buffer.from('0123456789abcdef');
        const h = await driveUntil(scheduler, simFs.open('/faults/short.bin', 'w+'));
        let written = 0;
        let writeCalls = 0;
        while (written < payload.length) {
            const { bytesWritten } = await driveUntil(
                scheduler,
                h.write(payload, written, payload.length - written)
            );
            expect(bytesWritten).toBeGreaterThan(0);
            if (payload.length - written > 1) {
                expect(bytesWritten).toBeLessThan(payload.length - written);
            }
            written += bytesWritten;
            writeCalls += 1;
        }
        expect(writeCalls).toBeGreaterThan(1);
        await driveUntil(scheduler, h.sync());
        await driveUntil(scheduler, h.close());
        await simFsyncDir(simFs, scheduler, '/faults');
        expect(await driveUntil(scheduler, simFs.readFile('/faults/short.bin'))).toEqual(payload);

        // EIO / ENOSPC injections
        simFs.setFaultConfig({ shortWriteProb: 0, enospcProb: 1 });
        await expect(driveUntil(scheduler, simFs.writeFile('/faults/err.bin', 'x'))).rejects.toMatchObject({ code: 'ENOSPC' });

        simFs.setFaultConfig({ enospcProb: 0, eioWriteProb: 1 });
        await expect(driveUntil(scheduler, simFs.writeFile('/faults/err.bin', 'x'))).rejects.toMatchObject({ code: 'EIO' });

        simFs.setFaultConfig({ eioWriteProb: 0, eioReadProb: 1 });
        await expect(driveUntil(scheduler, simFs.readFile('/faults/short.bin'))).rejects.toMatchObject({ code: 'EIO' });

        simFs.setFaultConfig({ eioReadProb: 0, eioSyncProb: 1 });
        const hs = await driveUntil(scheduler, simFs.open('/faults/short.bin', 'r+'));
        await expect(driveUntil(scheduler, hs.sync())).rejects.toMatchObject({ code: 'EIO' });

        // Torn write on crash
        simFs.setFaultConfig({ eioSyncProb: 0, tornWriteOnCrashProb: 1 });
        await driveUntil(scheduler, hs.write(Buffer.from('ZZZZZZZZZZZZZZZZ'), 0, 16, 0));
        simFs.crash();
        const afterTorn = await driveUntil(scheduler, simFs.readFile('/faults/short.bin'));
        expect(afterTorn.length).toBe(16);
        expect(afterTorn.equals(payload)).toBe(false);
        expect(afterTorn.equals(Buffer.from('ZZZZZZZZZZZZZZZZ'))).toBe(false);

        // Bitrot injection modifies durable data
        const beforeBitrot = await driveUntil(scheduler, simFs.readFile('/faults/short.bin'));
        simFs.injectBitrot('/faults/short.bin', 0);
        simFs.crash();
        const afterBitrot = await driveUntil(scheduler, simFs.readFile('/faults/short.bin'));
        expect(afterBitrot[0]).not.toBe(beforeBitrot[0]);
    });
});

describe('DST Kernel: SimEnv determinism & RealEnv parity', () => {
    /**
     * Run a randomized multi-task filesystem/timer workload inside `SimEnv` and return final digests.
     * @param {string} seed
     */
    async function runDeterministicWorkload(seed) {
        const env = new SimEnv(seed, {
            buggifyEnabled: true,
            scheduler: { fuzzOrdering: true },
            faultConfig: {
                ioDelayMs: { min: 0, max: 5 },
                shortWriteProb: 0.35,
                eioWriteProb: 0.1,
                tornWriteOnCrashProb: 0.25
            }
        });

        await driveUntil(env.scheduler, env.fs.mkdir('/wal'));
        await simFsyncDir(env.fs, env.scheduler, '/');
        await simFsyncDir(env.fs, env.scheduler, '/wal');

        for (let step = 0; step < 30; step++) {
            const name = `/wal/seg_${env.rng.nextInt(1, 3)}.log`;
            const msg = `${env.rng.randomUUID()}:${env.clock.now()}\n`;
            env.recordEvent('append', { step, name });

            try {
                const handle = await driveUntil(env.scheduler, env.fs.open(name, 'a+'));
                try {
                    const buf = Buffer.from(msg, 'utf8');
                    let off = 0;
                    while (off < buf.length) {
                        const { bytesWritten } = await driveUntil(
                            env.scheduler,
                            handle.write(buf, off, buf.length - off)
                        );
                        off += bytesWritten;
                    }
                    if (env.rng.buggify(0.6)) {
                        await driveUntil(env.scheduler, handle.sync());
                        await simFsyncDir(env.fs, env.scheduler, '/wal');
                    }
                } finally {
                    await driveUntil(env.scheduler, handle.close());
                }
            } catch (err) {
                env.recordEvent('fault', { code: err.code });
            }

            if (env.rng.chance(0.2)) {
                env.crash();
            } else {
                await env.scheduler.advanceBy(env.rng.nextInt(1, 10));
            }
        }

        return {
            stateHash: env.stateHash(),
            clockNow: env.clock.now(),
            rngHash: env.rng.stateHash(),
            trace: env.getTrace()
        };
    }

    test('identical seeds produce identical stateHash, virtual clock, RNG state, and event traces', async () => {
        const run1 = await runDeterministicWorkload('0xdeadbeefcafebabe');
        const run2 = await runDeterministicWorkload('0xdeadbeefcafebabe');
        const run3 = await runDeterministicWorkload('0xdeadbeefcafebabf');

        expect(run1).toEqual(run2);
        expect(run1.stateHash).not.toBe(run3.stateHash);
    });

    test('RealEnv exposes compatible fs, clock, and rng interfaces', async () => {
        expect(defaultRealEnv).toBeInstanceOf(RealEnv);
        expect(defaultRealEnv.isSimulated).toBe(false);
        expect(defaultRealEnv.rng.buggify(1)).toBe(false);
        expect(defaultRealEnv.rng.randomUUID()).toMatch(/^[0-9a-f-]{36}$/);
        expect(defaultRealEnv.rng.randomBytes(8)).toHaveLength(8);
        expect(typeof defaultRealEnv.clock.now()).toBe('number');
        expect(typeof defaultRealEnv.clock.hrtimeMs()).toBe('number');

        const tmpDir = await defaultRealEnv.fs.mkdtemp(path.join(os.tmpdir(), 'rel-env-test-'));
        try {
            const filePath = path.join(tmpDir, 'probe.txt');
            await defaultRealEnv.fs.writeFile(filePath, 'ok', 'utf8');
            expect(await defaultRealEnv.fs.readFile(filePath, 'utf8')).toBe('ok');
            await defaultRealEnv.clock.sleep(1);
        } finally {
            await defaultRealEnv.fs.rm(tmpDir, { recursive: true, force: true });
        }
    });
});

describe('DST Kernel: SimNet in-memory TCP, fragmentation, and partitions', () => {
    test('delivers fragmented packets in order over virtual time and enforces partition/reset faults', async () => {
        const env = new SimEnv('0xabc123');
        env.net.setFaultConfig({ latencyMs: { min: 2, max: 6 }, maxChunkBytes: 4 });

        const receivedServer = [];
        const server = env.net.createServer((sock) => {
            sock.on('data', (chunk) => {
                receivedServer.push(chunk.toString('utf8'));
                sock.write(Buffer.from(chunk.toString('utf8').toUpperCase()));
            });
        });

        await driveUntil(env.scheduler, new Promise((resolve) => server.listen(5432, '127.0.0.1', resolve)));
        expect(server.address()).toEqual({ address: '127.0.0.1', port: 5432, family: 'IPv4' });

        const receivedClient = [];
        const client = env.net.connect({ host: '127.0.0.1', port: 5432 });
        client.on('data', (chunk) => receivedClient.push(chunk.toString('utf8')));
        await driveUntil(env.scheduler, new Promise((resolve) => client.once('connect', resolve)));

        client.write('hello_sim_network');
        await env.scheduler.runUntilIdle();
        expect(receivedServer.join('')).toBe('hello_sim_network');
        expect(receivedServer.length).toBeGreaterThan(1);
        expect(receivedClient.join('')).toBe('HELLO_SIM_NETWORK');
        expect(env.clock.now()).toBeGreaterThan(0);

        // Partition blocks new connections with ECONNREFUSED and resetting drops active sockets.
        let resetErr = null;
        client.on('error', (err) => {
            resetErr = err;
        });
        env.net.partition('127.0.0.1', '127.0.0.1');
        env.net.resetAllConnections('127.0.0.1', 5432);
        await env.scheduler.runUntilIdle();
        expect(resetErr?.code).toBe('ECONNRESET');

        let refusedErr = null;
        const blockedClient = env.net.connect({ host: '127.0.0.1', port: 5432 });
        blockedClient.on('error', (err) => {
            refusedErr = err;
        });
        await env.scheduler.runUntilIdle();
        expect(refusedErr?.code).toBe('ECONNREFUSED');

        env.net.heal('127.0.0.1', '127.0.0.1');
        const client2 = env.net.connect({ host: '127.0.0.1', port: 5432 });
        await driveUntil(env.scheduler, new Promise((resolve) => client2.once('connect', resolve)));
        client2.destroy();
        await driveUntil(env.scheduler, new Promise((resolve) => server.close(resolve)));
    });
});
