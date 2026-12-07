import { execFile } from 'node:child_process';
import fs from 'node:fs/promises';
import path from 'node:path';
import { promisify } from 'node:util';
import { fsyncDirectory } from '../storage/lsm/VersionSet.js';
import { defaultRealEnv } from './env/index.js';

const execFileAsync = promisify(execFile);

export const LOCK_FILENAME = 'postmaster.pid';

// Tracks canonical data directory paths currently locked by this Node.js process
// so two DatabaseManager instances cannot open the same directory concurrently.
const activeLockPaths = new Set();

const MAX_ACQUIRE_ATTEMPTS = 3;
const CORRUPT_LOCK_GRACE_MS = 2000;
const PROCESS_LSTART_TOLERANCE_MS = 5000;
const PS_LSTART_RE = /^\s*([A-Za-z]{3}\s+[A-Za-z]{3}\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}\s+\d{4})(?:\s+(.*))?$/;

/**
 * Checks whether a process with the given PID is currently alive on the host OS.
 * @param {number} pid - Positive integer OS process identifier
 * @returns {boolean} True if the process exists or cannot be signaled due to permissions
 */
export function isProcessAlive(pid) {
    if (!Number.isSafeInteger(pid) || pid <= 0) {
        return false;
    }
    try {
        process.kill(pid, 0);
        return true;
    } catch (err) {
        if (err.code === 'ESRCH') {
            return false;
        }
        // EPERM (owned by another user) or any unexpected signal error means we must not assume it is dead
        return true;
    }
}

/**
 * Queries OS-level start-time / identity metadata for `pid` when permitted by the host OS.
 * Used to distinguish the original lock holder from a later unrelated process that reused its PID.
 * @param {number} pid - Positive integer OS process identifier
 * @returns {Promise<{ alive: boolean, procStartTicks?: string, lstart?: string, lstartMs?: number, command?: string }>}
 */
export async function inspectProcessIdentity(pid) {
    if (!isProcessAlive(pid)) {
        return { alive: false };
    }

    if (process.platform === 'linux') {
        try {
            const statStr = await fs.readFile(`/proc/${pid}/stat`, 'utf8');
            const rparen = statStr.lastIndexOf(')');
            if (rparen !== -1) {
                const fields = statStr.slice(rparen + 2).trim().split(/\s+/);
                const procStartTicks = fields[19];
                const comm = statStr.slice(statStr.indexOf('(') + 1, rparen);
                if (procStartTicks) {
                    return { alive: true, procStartTicks, command: comm };
                }
            }
        } catch (err) {
            if (err.code === 'ENOENT' || err.code === 'ESRCH') {
                return { alive: false };
            }
        }
    }

    if (process.platform !== 'win32') {
        try {
            const { stdout } = await execFileAsync('ps', ['-o', 'lstart=,comm=', '-p', String(pid)], {
                timeout: 1000
            });
            const line = stdout.trim().split('\n')[0]?.trim() || '';
            const match = PS_LSTART_RE.exec(line);
            if (match) {
                const lstart = match[1].replace(/\s+/g, ' ').trim();
                const lstartMs = Date.parse(lstart);
                const command = match[2]?.trim() || undefined;
                return {
                    alive: true,
                    lstart,
                    ...(Number.isFinite(lstartMs) ? { lstartMs } : {}),
                    ...(command ? { command } : {})
                };
            }
        } catch {
            // Sandboxed or permission-restricted environments may disallow `ps`;
            // re-check signal liveliness and fail safe when verification is unavailable.
            if (!isProcessAlive(pid)) {
                return { alive: false };
            }
        }
    }

    return { alive: isProcessAlive(pid) };
}

/**
 * Evaluates whether the process described by a `postmaster.pid` payload is still the live
 * lock holder, detecting both dead PIDs and OS PID reuse via recorded start-time metadata.
 * @param {Object} lockEntry - Parsed `postmaster.pid` JSON object
 * @param {(pid: number) => Promise<Object>} [inspectFn=inspectProcessIdentity] - Process inspector
 * @returns {Promise<{ alive: boolean, reason: string }>}
 */
export async function isLockOwnerAlive(lockEntry, inspectFn = inspectProcessIdentity) {
    const pid = lockEntry?.pid;
    if (!Number.isSafeInteger(pid) || pid <= 0) {
        return { alive: false, reason: 'invalid_pid' };
    }
    if (!isProcessAlive(pid)) {
        return { alive: false, reason: 'dead_pid' };
    }

    const info = await inspectFn(pid).catch(() => ({ alive: isProcessAlive(pid) }));
    if (!info || info.alive === false) {
        return { alive: false, reason: 'dead_pid' };
    }

    if (lockEntry.procStartTicks && info.procStartTicks && String(lockEntry.procStartTicks) !== String(info.procStartTicks)) {
        return { alive: false, reason: 'pid_reused_start_ticks' };
    }

    if (lockEntry.procLstart && info.lstart && String(lockEntry.procLstart) !== String(info.lstart)) {
        return { alive: false, reason: 'pid_reused_lstart' };
    }

    const lockStartMs = Number.isFinite(lockEntry.processStartedAtMs)
        ? lockEntry.processStartedAtMs
        : Date.parse(lockEntry.startedAt || '');
    if (Number.isFinite(info.lstartMs) && Number.isFinite(lockStartMs)) {
        if ((info.lstartMs - lockStartMs) > PROCESS_LSTART_TOLERANCE_MS) {
            return { alive: false, reason: 'pid_reused_newer_process' };
        }
    }

    return { alive: true, reason: 'live' };
}

/**
 * Creates an Error tagged with `code = 'ELOCKED'` for lock contention failures.
 * @param {string} message
 * @returns {Error}
 */
function createLockError(message) {
    const err = new Error(message);
    err.code = 'ELOCKED';
    return err;
}

/**
 * Manages an exclusive `postmaster.pid`-style lockfile inside a cluster data directory
 * to prevent concurrent multi-process or multi-instance access from corrupting storage.
 */
export class DataDirLock {
    /**
     * @param {string} dataDir - Root cluster data directory to lock
     * @param {Object} [options={}]
     * @param {(pid: number) => Promise<Object>} [options.inspectProcess] - Optional OS process inspector override
     * @param {import('./env/RealEnv.js').RealEnv|import('./env/SimEnv.js').SimEnv} [options.env=defaultRealEnv]
     */
    constructor(dataDir, options = {}) {
        this.dataDir = dataDir;
        this.env = options.env || defaultRealEnv;
        this.lockPath = path.join(dataDir, LOCK_FILENAME);
        this.canonicalPath = null;
        this.acquired = false;
        this._lockToken = this.env.rng.randomUUID();
        this._inspectProcess = typeof options.inspectProcess === 'function'
            ? options.inspectProcess
            : inspectProcessIdentity;
    }

    _getLockRegistry() {
        return this.env._activeLocks || activeLockPaths;
    }

    /**
     * Exclusively acquires the data-directory lockfile, reclaiming stale lockfiles left behind
     * by dead processes (`ESRCH`) while failing immediately if a live process holds the lock.
     * @returns {Promise<void>}
     */
    async acquire() {
        if (this.acquired) {
            return;
        }

        await this.env.fs.mkdir(this.dataDir, { recursive: true });
        const canonicalPath = await this.env.fs.realpath(this.dataDir);
        const lockRegistry = this._getLockRegistry();

        if (lockRegistry.has(canonicalPath)) {
            throw createLockError(
                `Data directory "${this.dataDir}" is already locked by this process (PID ${process.pid})`
            );
        }

        // Reserve the canonical path synchronously after resolving realpath so concurrent
        // in-process open() calls cannot race past the check while awaiting filesystem I/O.
        lockRegistry.add(canonicalPath);

        try {
            const nowMs = this.env.clock.now();
            const processStartedAtMs = this.env.isSimulated
                ? nowMs
                : Math.round(nowMs - process.uptime() * 1000);
            const selfIdentity = this.env.isSimulated
                ? null
                : await this._inspectProcess(process.pid).catch(() => null);
            const payload = JSON.stringify({
                pid: process.pid,
                startedAt: new Date(nowMs).toISOString(),
                processStartedAtMs,
                ...(this.env.isSimulated ? { simBootId: this.env.bootId } : {}),
                ...(selfIdentity?.procStartTicks ? { procStartTicks: selfIdentity.procStartTicks } : {}),
                ...(selfIdentity?.lstart ? { procLstart: selfIdentity.lstart } : {}),
                execPath: process.execPath,
                dataDir: canonicalPath,
                token: this._lockToken
            }) + '\n';

            for (let attempt = 0; attempt < MAX_ACQUIRE_ATTEMPTS; attempt++) {
                try {
                    // eslint-disable-next-line no-await-in-loop
                    const handle = await this.env.fs.open(this.lockPath, 'wx', 0o600);
                    try {
                        // eslint-disable-next-line no-await-in-loop
                        await handle.writeFile(payload, 'utf8');
                        // eslint-disable-next-line no-await-in-loop
                        await handle.sync();
                    } finally {
                        // eslint-disable-next-line no-await-in-loop
                        await handle.close();
                    }
                    // eslint-disable-next-line no-await-in-loop
                    await fsyncDirectory(canonicalPath, this.env);

                    this.canonicalPath = canonicalPath;
                    this.acquired = true;
                    return;
                } catch (err) {
                    if (err.code !== 'EEXIST') {
                        throw err;
                    }

                    // eslint-disable-next-line no-await-in-loop
                    const outcome = await this._inspectAndMaybeCleanExistingLock(attempt, canonicalPath);
                    if (outcome === 'retry') {
                        continue;
                    }
                    throw outcome;
                }
            }

            throw createLockError(
                `Data directory "${this.dataDir}" is locked by a concurrent process (lockfile: ${this.lockPath})`
            );
        } catch (err) {
            lockRegistry.delete(canonicalPath);
            throw err;
        }
    }

    /**
     * Inspects an existing `postmaster.pid` after `EEXIST`, returning `'retry'` when a stale
     * or corrupt lock was reclaimed (or disappeared) and an Error when a live holder exists.
     * @param {number} attempt - Zero-based retry attempt index
     * @returns {Promise<'retry'|Error>}
     * @private
     */
    async _inspectAndMaybeCleanExistingLock(attempt, canonicalPath) {
        let raw;
        let stat;
        try {
            [raw, stat] = await Promise.all([
                this.env.fs.readFile(this.lockPath, 'utf8'),
                this.env.fs.stat(this.lockPath)
            ]);
        } catch (readErr) {
            if (readErr.code === 'ENOENT') {
                return 'retry';
            }
            throw readErr;
        }

        let existing = null;
        try {
            if (raw.trim()) {
                existing = JSON.parse(raw.trim());
            }
        } catch {
            existing = null;
        }

        const existingPid = existing?.pid;
        if (this.env.isSimulated) {
            if (existing && Number.isSafeInteger(existing.simBootId) && existing.simBootId === this.env.bootId) {
                return createLockError(
                    `Data directory "${this.dataDir}" is already locked by another simulated instance (bootId ${this.env.bootId}, lockfile: ${this.lockPath})`
                );
            }
            if (existing) {
                await this.env.fs.unlink(this.lockPath).catch((unlinkErr) => {
                    if (unlinkErr.code !== 'ENOENT') {
                        throw unlinkErr;
                    }
                });
                await fsyncDirectory(canonicalPath || this.dataDir, this.env);
                return 'retry';
            }
        } else if (Number.isSafeInteger(existingPid) && existingPid > 0) {
            const ownerStatus = await isLockOwnerAlive(existing, this._inspectProcess);
            if (ownerStatus.alive) {
                return createLockError(
                    `Data directory "${this.dataDir}" is already locked by another running process (PID ${existingPid}, lockfile: ${this.lockPath})`
                );
            }

            console.warn(
                `DataDirLock: reclaiming stale lockfile ${this.lockPath} from PID ${existingPid} (${ownerStatus.reason})`
            );
            await this.env.fs.unlink(this.lockPath).catch((unlinkErr) => {
                if (unlinkErr.code !== 'ENOENT') {
                    throw unlinkErr;
                }
            });
            await fsyncDirectory(canonicalPath || this.dataDir, this.env);
            return 'retry';
        }

        // An empty or half-written lockfile may belong to a sibling process currently inside
        // writeFile() right after 'wx' succeeded; wait briefly before treating it as corrupt.
        const ageMs = this.env.clock.now() - stat.mtimeMs;
        if (ageMs < CORRUPT_LOCK_GRACE_MS && attempt === 0) {
            await new Promise((resolve) => this.env.clock.setTimeout(resolve, 50));
            return 'retry';
        }

        console.warn(`DataDirLock: removing corrupt or empty stale lockfile ${this.lockPath}`);
        await this.env.fs.unlink(this.lockPath).catch((unlinkErr) => {
            if (unlinkErr.code !== 'ENOENT') {
                throw unlinkErr;
            }
        });
        await fsyncDirectory(canonicalPath || this.dataDir, this.env);
        return 'retry';
    }

    /**
     * Releases the lockfile if this instance currently holds it, verifying the ownership token
     * before unlinking so externally replaced lockfiles are never clobbered.
     * @returns {Promise<void>}
     */
    async release() {
        if (!this.acquired) {
            return;
        }

        const canonicalPath = this.canonicalPath;
        this.acquired = false;
        this.canonicalPath = null;
        if (canonicalPath) {
            this._getLockRegistry().delete(canonicalPath);
        }

        try {
            const raw = await this.env.fs.readFile(this.lockPath, 'utf8');
            const parsed = JSON.parse(raw.trim());
            if (parsed?.token !== this._lockToken) {
                return;
            }
        } catch (err) {
            if (err.code === 'ENOENT') {
                return;
            }
            // If unreadable/corrupt, avoid unlinking something we cannot verify as ours
            return;
        }

        await this.env.fs.unlink(this.lockPath).catch((err) => {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        });
        await fsyncDirectory(canonicalPath || this.dataDir, this.env).catch((err) => {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        });
    }
}
