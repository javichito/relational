import { jest } from '@jest/globals';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { DataDirLock, LOCK_FILENAME, isProcessAlive } from '../utils/DataDirLock.js';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, '..');

/**
 * Runs a small Node child script using the provided module code and returns its exit code and output.
 * @param {string} script - ES module JavaScript source to run with `node --input-type=module -e`
 * @returns {Promise<{ code: number|null, stdout: string, stderr: string }>}
 */
function runNodeChild(script) {
    return new Promise((resolve, reject) => {
        const child = spawn(process.execPath, ['--input-type=module', '-e', script], {
            cwd: REPO_ROOT,
            stdio: ['ignore', 'pipe', 'pipe']
        });
        let stdout = '';
        let stderr = '';
        child.stdout.on('data', (chunk) => {
            stdout += chunk.toString();
        });
        child.stderr.on('data', (chunk) => {
            stderr += chunk.toString();
        });
        child.on('error', reject);
        child.on('exit', (code) => {
            resolve({ code, stdout, stderr });
        });
    });
}

/**
 * Finds an unused PID that is guaranteed not to be alive on the current OS.
 * @returns {number}
 */
function findDeadPid() {
    for (let candidate = 999999; candidate >= 900000; candidate--) {
        if (!isProcessAlive(candidate)) {
            return candidate;
        }
    }
    throw new Error('Could not find an unused dead PID for stale-lock test');
}

describe('DataDirLock (postmaster.pid)', () => {
    let tempDirs = [];

    async function makeTempDir() {
        const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-lock-test-'));
        tempDirs.push(dir);
        return dir;
    }

    afterEach(async () => {
        for (const dir of tempDirs) {
            await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
        }
        tempDirs = [];
    });

    test('DatabaseManager.open() creates postmaster.pid and closeAll() removes it', async () => {
        const dir = await makeTempDir();
        const lockPath = path.join(dir, LOCK_FILENAME);
        const manager = new DatabaseManager(dir);

        await manager.open();
        try {
            const raw = await fs.readFile(lockPath, 'utf8');
            const parsed = JSON.parse(raw.trim());
            expect(parsed.pid).toBe(process.pid);
            expect(parsed.dataDir).toBe(await fs.realpath(dir));
            expect(typeof parsed.token).toBe('string');
            expect(parsed.token.length).toBeGreaterThan(0);
        } finally {
            await manager.closeAll();
        }

        await expect(fs.stat(lockPath)).rejects.toMatchObject({ code: 'ENOENT' });
    });

    test('second DatabaseManager in the same process is rejected with ELOCKED', async () => {
        const dir = await makeTempDir();
        const m1 = new DatabaseManager(dir);
        const m2 = new DatabaseManager(dir);

        await m1.open();
        try {
            await expect(m2.open()).rejects.toMatchObject({ code: 'ELOCKED' });

            // Concurrent racing opens in the same process also allow only one winner
            const lockPath = path.join(dir, LOCK_FILENAME);
            const raw = await fs.readFile(lockPath, 'utf8');
            expect(JSON.parse(raw.trim()).pid).toBe(process.pid);
        } finally {
            await m1.closeAll();
        }

        // After m1 closes, m2 can acquire cleanly
        await m2.open();
        await m2.closeAll();
    });

    test('second OS process targeting a locked dataDir fails immediately with ELOCKED', async () => {
        const dir = await makeTempDir();
        const manager = new DatabaseManager(dir);
        await manager.open();

        try {
            const childResult = await runNodeChild(`
                import { DatabaseManager } from './execution-engine/DatabaseManager.js';
                const mgr = new DatabaseManager(${JSON.stringify(dir)});
                try {
                    await mgr.open();
                    console.error('UNEXPECTED_OPEN_SUCCESS');
                    await mgr.closeAll();
                    process.exit(2);
                } catch (err) {
                    console.log(JSON.stringify({ code: err.code, message: err.message }));
                    process.exit(0);
                }
            `);

            expect(childResult.code).toBe(0);
            const outcome = JSON.parse(childResult.stdout.trim());
            expect(outcome.code).toBe('ELOCKED');
            expect(outcome.message).toContain(String(process.pid));

            // Original lockfile remains intact
            const raw = await fs.readFile(path.join(dir, LOCK_FILENAME), 'utf8');
            expect(JSON.parse(raw.trim()).pid).toBe(process.pid);
        } finally {
            await manager.closeAll();
        }
    });

    test('reclaims stale postmaster.pid after dead PID / SIGKILL crash', async () => {
        const dir = await makeTempDir();
        const lockPath = path.join(dir, LOCK_FILENAME);

        // Spawn a real child process, hold the lock, then SIGKILL it so postmaster.pid remains on disk
        const holder = spawn(
            process.execPath,
            [
                '--input-type=module',
                '-e',
                `
                import { DatabaseManager } from './execution-engine/DatabaseManager.js';
                const mgr = new DatabaseManager(${JSON.stringify(dir)});
                await mgr.open();
                console.log('LOCKED');
                setInterval(() => {}, 1000);
                `
            ],
            { cwd: REPO_ROOT, stdio: ['ignore', 'pipe', 'pipe'] }
        );

        await new Promise((resolve, reject) => {
            let out = '';
            const timer = setTimeout(() => reject(new Error('Child failed to lock in time')), 5000);
            holder.stdout.on('data', (chunk) => {
                out += chunk.toString();
                if (out.includes('LOCKED')) {
                    clearTimeout(timer);
                    resolve();
                }
            });
            holder.on('error', (err) => {
                clearTimeout(timer);
                reject(err);
            });
        });

        const holderPid = holder.pid;
        holder.kill('SIGKILL');
        await new Promise((resolve) => holder.on('exit', resolve));
        expect(isProcessAlive(holderPid)).toBe(false);

        // Stale lockfile still exists on disk from the SIGKILL crash
        const staleRaw = await fs.readFile(lockPath, 'utf8');
        expect(JSON.parse(staleRaw.trim()).pid).toBe(holderPid);

        // New DatabaseManager reclaims the stale lockfile and starts cleanly
        const warnSpy = jest.spyOn(console, 'warn').mockImplementation(() => {});
        const recovered = new DatabaseManager(dir);
        try {
            await recovered.open();
            const newRaw = await fs.readFile(lockPath, 'utf8');
            expect(JSON.parse(newRaw.trim()).pid).toBe(process.pid);
        } finally {
            warnSpy.mockRestore();
            await recovered.closeAll();
        }
    });

    test('concurrent racing DataDirLock.acquire() on stale lockfile grants lock to only one caller', async () => {
        const dir = await makeTempDir();
        const lockPath = path.join(dir, LOCK_FILENAME);
        const deadPid = findDeadPid();
        await fs.writeFile(
            lockPath,
            JSON.stringify({ pid: deadPid, startedAt: '2020-01-01T00:00:00.000Z', dataDir: dir, token: 'dead' }) + '\n',
            'utf8'
        );

        const warnSpy = jest.spyOn(console, 'warn').mockImplementation(() => {});
        const lockA = new DataDirLock(dir);
        const lockB = new DataDirLock(dir);
        try {
            const results = await Promise.allSettled([lockA.acquire(), lockB.acquire()]);
            const fulfilled = results.filter((r) => r.status === 'fulfilled');
            const rejected = results.filter((r) => r.status === 'rejected');

            expect(fulfilled).toHaveLength(1);
            expect(rejected).toHaveLength(1);
            expect(rejected[0].reason.code).toBe('ELOCKED');
        } finally {
            warnSpy.mockRestore();
            await lockA.release();
            await lockB.release();
        }
    });

    test('open() failure after lock acquisition releases postmaster.pid cleanly', async () => {
        const dir = await makeTempDir();
        // Corrupt DATABASES_MANIFEST is tolerated, so make databases path a file instead of a directory to fail mkdir
        await fs.writeFile(path.join(dir, 'databases'), 'not-a-directory', 'utf8');

        const manager = new DatabaseManager(dir);
        await expect(manager.open()).rejects.toThrow();

        await expect(fs.stat(path.join(dir, LOCK_FILENAME))).rejects.toMatchObject({ code: 'ENOENT' });
    });
});
