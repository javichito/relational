import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fsyncDirectory } from '../storage/lsm/VersionSet.js';

export const LOCK_FILENAME = 'postmaster.pid';

// Tracks canonical data directory paths currently locked by this Node.js process
// so two DatabaseManager instances cannot open the same directory concurrently.
const activeLockPaths = new Set();

const MAX_ACQUIRE_ATTEMPTS = 3;
const CORRUPT_LOCK_GRACE_MS = 2000;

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
     */
    constructor(dataDir) {
        this.dataDir = dataDir;
        this.lockPath = path.join(dataDir, LOCK_FILENAME);
        this.canonicalPath = null;
        this.acquired = false;
        this._lockToken = crypto.randomUUID();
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

        await fs.mkdir(this.dataDir, { recursive: true });
        const canonicalPath = await fs.realpath(this.dataDir);

        if (activeLockPaths.has(canonicalPath)) {
            throw createLockError(
                `Data directory "${this.dataDir}" is already locked by this process (PID ${process.pid})`
            );
        }

        // Reserve the canonical path synchronously after resolving realpath so concurrent
        // in-process open() calls cannot race past the check while awaiting filesystem I/O.
        activeLockPaths.add(canonicalPath);

        try {
            const payload = JSON.stringify({
                pid: process.pid,
                startedAt: new Date().toISOString(),
                dataDir: canonicalPath,
                token: this._lockToken
            }) + '\n';

            for (let attempt = 0; attempt < MAX_ACQUIRE_ATTEMPTS; attempt++) {
                try {
                    // eslint-disable-next-line no-await-in-loop
                    const handle = await fs.open(this.lockPath, 'wx', 0o600);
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
                    await fsyncDirectory(canonicalPath);

                    this.canonicalPath = canonicalPath;
                    this.acquired = true;
                    return;
                } catch (err) {
                    if (err.code !== 'EEXIST') {
                        throw err;
                    }

                    // eslint-disable-next-line no-await-in-loop
                    const outcome = await this._inspectAndMaybeCleanExistingLock(attempt);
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
            activeLockPaths.delete(canonicalPath);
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
    async _inspectAndMaybeCleanExistingLock(attempt) {
        let raw;
        let stat;
        try {
            [raw, stat] = await Promise.all([
                fs.readFile(this.lockPath, 'utf8'),
                fs.stat(this.lockPath)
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
        if (Number.isSafeInteger(existingPid) && existingPid > 0) {
            if (isProcessAlive(existingPid)) {
                return createLockError(
                    `Data directory "${this.dataDir}" is already locked by another running process (PID ${existingPid}, lockfile: ${this.lockPath})`
                );
            }

            console.warn(
                `DataDirLock: reclaiming stale lockfile ${this.lockPath} from dead PID ${existingPid}`
            );
            await fs.unlink(this.lockPath).catch((unlinkErr) => {
                if (unlinkErr.code !== 'ENOENT') {
                    throw unlinkErr;
                }
            });
            return 'retry';
        }

        // An empty or half-written lockfile may belong to a sibling process currently inside
        // writeFile() right after 'wx' succeeded; wait briefly before treating it as corrupt.
        const ageMs = Date.now() - stat.mtimeMs;
        if (ageMs < CORRUPT_LOCK_GRACE_MS && attempt === 0) {
            await new Promise((resolve) => setTimeout(resolve, 50));
            return 'retry';
        }

        console.warn(`DataDirLock: removing corrupt or empty stale lockfile ${this.lockPath}`);
        await fs.unlink(this.lockPath).catch((unlinkErr) => {
            if (unlinkErr.code !== 'ENOENT') {
                throw unlinkErr;
            }
        });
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
            activeLockPaths.delete(canonicalPath);
        }

        try {
            const raw = await fs.readFile(this.lockPath, 'utf8');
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

        await fs.unlink(this.lockPath).catch((err) => {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        });
        await fsyncDirectory(canonicalPath || this.dataDir).catch((err) => {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        });
    }
}
