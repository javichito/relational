import crypto from 'node:crypto';
import { execFile } from 'node:child_process';
import { createReadStream, createWriteStream } from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { promisify } from 'node:util';
import Mutex from '../../utils/Mutex.js';
import { fsyncDirectory } from './VersionSet.js';

const execFileAsync = promisify(execFile);

export const ARCHIVE_INDEX_FILENAME = 'ARCHIVE_INDEX.jsonl';

/**
 * Format a numeric archive sequence into its canonical WAL segment filename.
 * @param {number} seq - Positive integer archive sequence number
 * @returns {string}
 */
export function formatWalSegmentFilename(seq) {
    return `${String(seq).padStart(8, '0')}.wal`;
}

/**
 * Format a numeric archive sequence into its companion metadata sidecar filename.
 * @param {number} seq - Positive integer archive sequence number
 * @returns {string}
 */
export function formatWalMetaFilename(seq) {
    return `${String(seq).padStart(8, '0')}.meta.json`;
}

/**
 * Single-quote escape a value for safe POSIX `/bin/sh -c` interpolation.
 * @param {string} value - Raw path or filename string
 * @returns {string}
 */
export function shellEscapePosix(value) {
    return `'${String(value).replace(/'/g, `'\\''`)}'`;
}

/**
 * Flush dirty file pages to disk for crash-safe durability.
 * @param {string} filePath - Path to an existing file
 * @returns {Promise<void>}
 */
export async function fsyncFile(filePath) {
    const handle = await fs.open(filePath, 'r+');
    try {
        await handle.sync();
    } finally {
        await handle.close();
    }
}

/**
 * Compute the streaming SHA-256 digest and exact byte size of a file without buffering it in RAM.
 * @param {string} filePath - File to inspect
 * @returns {Promise<{ sha256: string, sizeBytes: number }>}
 */
export async function computeFileSha256(filePath) {
    const hash = crypto.createHash('sha256');
    let sizeBytes = 0;

    const meter = new Transform({
        transform(chunk, _encoding, callback) {
            sizeBytes += chunk.length;
            hash.update(chunk);
            callback(null, chunk);
        }
    });
    meter.resume();

    await pipeline(createReadStream(filePath), meter);
    return {
        sha256: hash.digest('hex'),
        sizeBytes
    };
}

/**
 * Atomically copy a file through a `.tmp` sibling, fsyncing both file data and parent directory
 * while streaming its SHA-256 digest and byte length.
 * @param {string} srcPath - Source file path
 * @param {string} destPath - Final destination file path
 * @returns {Promise<{ sha256: string, sizeBytes: number }>}
 */
export async function copyFileAtomicWithSha256(srcPath, destPath) {
    const tmpPath = `${destPath}.tmp`;
    const hash = crypto.createHash('sha256');
    let sizeBytes = 0;

    const hasher = new Transform({
        transform(chunk, _encoding, callback) {
            sizeBytes += chunk.length;
            hash.update(chunk);
            callback(null, chunk);
        }
    });

    try {
        await pipeline(createReadStream(srcPath), hasher, createWriteStream(tmpPath));
        await fsyncFile(tmpPath);
        await fs.rename(tmpPath, destPath);
        await fsyncDirectory(path.dirname(destPath));
        return {
            sha256: hash.digest('hex'),
            sizeBytes
        };
    } catch (err) {
        await fs.unlink(tmpPath).catch(() => {});
        throw err;
    }
}

/**
 * Atomically write UTF-8 content to `destPath` using temp-file + fsync + rename + dir fsync.
 * @param {string} destPath - Target file path
 * @param {string|Buffer} content - File payload
 * @returns {Promise<{ sha256: string, sizeBytes: number }>}
 */
export async function writeFileAtomicWithSha256(destPath, content) {
    const buf = Buffer.isBuffer(content) ? content : Buffer.from(content, 'utf8');
    const tmpPath = `${destPath}.tmp`;
    let handle = null;
    try {
        handle = await fs.open(tmpPath, 'w');
        await handle.writeFile(buf);
        await handle.sync();
        await handle.close();
        handle = null;

        await fs.rename(tmpPath, destPath);
        await fsyncDirectory(path.dirname(destPath));
        return {
            sha256: crypto.createHash('sha256').update(buf).digest('hex'),
            sizeBytes: buf.length
        };
    } catch (err) {
        if (handle) {
            await handle.close().catch(() => {});
        }
        await fs.unlink(tmpPath).catch(() => {});
        throw err;
    }
}

/**
 * Manages sequenced WAL segment archiving (`XXXXXXXX.wal` + `XXXXXXXX.meta.json` +
 * `ARCHIVE_INDEX.jsonl`) for continuous Point-in-Time Recovery (PITR).
 * Archiving runs before `UnifiedWal` truncates `unified.log` so any archive failure preserves
 * the live WAL intact.
 */
export class WalArchive {
    /**
     * @param {string} archiveRootDir - Root directory holding per-database WAL archive subdirectories
     * @param {string} [databaseName='relational'] - Database name for archive partitioning
     * @param {Object} [options]
     * @param {string|null} [options.archiveCommand=null] - Optional shell command supporting `%p` (full path) and `%f` (filename)
     * @param {number} [options.commandTimeoutMs=60000] - Execution timeout for `archiveCommand`
     */
    constructor(archiveRootDir, databaseName = 'relational', options = {}) {
        this.archiveRootDir = path.resolve(archiveRootDir);
        this.databaseName = databaseName;
        this.dbArchiveDir = path.join(this.archiveRootDir, databaseName);
        this.indexPath = path.join(this.dbArchiveDir, ARCHIVE_INDEX_FILENAME);
        this.archiveCommand = options.archiveCommand || null;
        this.commandTimeoutMs = options.commandTimeoutMs ?? 60_000;
        this.lastArchivedSeq = 0;
        this.nextSeq = 1;
        this._mutex = new Mutex();
    }

    /**
     * Initialize the per-database archive directory and load sequence state from `ARCHIVE_INDEX.jsonl`.
     * @returns {Promise<void>}
     */
    async open() {
        await fs.mkdir(this.dbArchiveDir, { recursive: true });
        const entries = await WalArchive.readIndex(this.archiveRootDir, this.databaseName);
        let maxSeq = 0;
        for (const entry of entries) {
            if (Number.isSafeInteger(entry.seq) && entry.seq > maxSeq) {
                maxSeq = entry.seq;
            }
        }
        this.lastArchivedSeq = maxSeq;
        this.nextSeq = maxSeq + 1;
    }

    /**
     * Archive the current contents of `sourceWalPath` into a numbered immutable segment before WAL truncation.
     * Skips cleanly and returns `null` when `sourceWalPath` does not exist or has zero bytes.
     * @param {string} sourceWalPath - Path to `unified.log`
     * @param {Object} [metadata]
     * @param {number|null} [metadata.minTxId=null] - Minimum MVCC txId observed in the segment
     * @param {number|null} [metadata.maxTxId=null] - Maximum MVCC txId observed in the segment
     * @param {number|null} [metadata.minCommitTimeMs=null] - Earliest commit wall-clock timestamp (ms)
     * @param {number|null} [metadata.maxCommitTimeMs=null] - Latest commit wall-clock timestamp (ms)
     * @param {Array<[number, number]>} [metadata.txCommitTimes=[]] - Sorted `[txId, commitTimeMs]` pairs
     * @returns {Promise<Object|null>} Archived segment metadata entry, or null if WAL was empty
     */
    async archiveWalFile(sourceWalPath, metadata = {}) {
        return this._mutex.runExclusive(async () => {
            let stat;
            try {
                stat = await fs.stat(sourceWalPath);
            } catch (err) {
                if (err.code === 'ENOENT') {
                    return null;
                }
                throw err;
            }
            if (stat.size === 0) {
                return null;
            }

            const seq = this.nextSeq;
            const filename = formatWalSegmentFilename(seq);
            const metaFilename = formatWalMetaFilename(seq);
            const destPath = path.join(this.dbArchiveDir, filename);
            const metaPath = path.join(this.dbArchiveDir, metaFilename);

            const { sha256, sizeBytes } = await copyFileAtomicWithSha256(sourceWalPath, destPath);
            const archivedAtMs = Date.now();
            const archivedAt = new Date(archivedAtMs).toISOString();

            const indexEntry = {
                seq,
                filename,
                database: this.databaseName,
                archivedAt,
                archivedAtMs,
                sizeBytes,
                sha256,
                minTxId: metadata.minTxId ?? null,
                maxTxId: metadata.maxTxId ?? null,
                minCommitTimeMs: metadata.minCommitTimeMs ?? null,
                maxCommitTimeMs: metadata.maxCommitTimeMs ?? null
            };

            const sidecar = {
                ...indexEntry,
                txCommitTimes: Array.isArray(metadata.txCommitTimes) ? metadata.txCommitTimes : []
            };

            try {
                await writeFileAtomicWithSha256(metaPath, `${JSON.stringify(sidecar, null, 2)}\n`);

                if (this.archiveCommand) {
                    const replacements = {
                        '%p': shellEscapePosix(destPath),
                        '%f': shellEscapePosix(filename)
                    };
                    // Single-pass replacement guarantees paths/filenames containing `%p` or `%f` are never re-expanded.
                    const renderedCommand = this.archiveCommand.replace(/%[pf]/g, (token) => replacements[token]);
                    await execFileAsync('/bin/sh', ['-c', renderedCommand], {
                        timeout: this.commandTimeoutMs
                    });
                }

                const handle = await fs.open(this.indexPath, 'a+');
                try {
                    await handle.writeFile(`${JSON.stringify(indexEntry)}\n`, 'utf8');
                    await handle.sync();
                } finally {
                    await handle.close();
                }
                await fsyncDirectory(this.dbArchiveDir);
            } catch (err) {
                await fs.unlink(destPath).catch(() => {});
                await fs.unlink(metaPath).catch(() => {});
                throw new Error(`WAL archive failed for segment ${filename}: ${err.message}`, { cause: err });
            }

            this.lastArchivedSeq = seq;
            this.nextSeq = seq + 1;
            return {
                ...indexEntry,
                filePath: destPath
            };
        });
    }

    /**
     * Read and parse `ARCHIVE_INDEX.jsonl` for `databaseName`, sorted ascending by sequence number.
     * @param {string} archiveRootDir - Root WAL archive directory
     * @param {string} [databaseName='relational'] - Database name
     * @returns {Promise<Array<Object>>}
     */
    static async readIndex(archiveRootDir, databaseName = 'relational') {
        const indexPath = path.join(path.resolve(archiveRootDir), databaseName, ARCHIVE_INDEX_FILENAME);
        let content;
        try {
            content = await fs.readFile(indexPath, 'utf8');
        } catch (err) {
            if (err.code === 'ENOENT') {
                return [];
            }
            throw err;
        }

        const entries = [];
        for (const rawLine of content.split('\n')) {
            const line = rawLine.trim();
            if (!line) continue;
            try {
                const parsed = JSON.parse(line);
                if (parsed && Number.isSafeInteger(parsed.seq) && parsed.seq > 0) {
                    entries.push(parsed);
                }
            } catch {
                // Tolerate an interrupted trailing index line written right before a crash.
                console.error(`WalArchive: skipping malformed index line in ${indexPath}`);
            }
        }
        return entries.sort((a, b) => a.seq - b.seq);
    }

    /**
     * Read detailed commit timestamp sidecar metadata (`XXXXXXXX.meta.json`) for a single archived segment.
     * @param {string} archiveRootDir - Root WAL archive directory
     * @param {string} databaseName - Database name
     * @param {number} seq - Segment sequence number
     * @returns {Promise<Object|null>}
     */
    static async readSegmentMeta(archiveRootDir, databaseName, seq) {
        const metaPath = path.join(
            path.resolve(archiveRootDir),
            databaseName,
            formatWalMetaFilename(seq)
        );
        try {
            const raw = await fs.readFile(metaPath, 'utf8');
            return JSON.parse(raw);
        } catch (err) {
            if (err.code === 'ENOENT') {
                return null;
            }
            throw err;
        }
    }

    /**
     * Verify that an archived WAL segment file exists and matches its recorded SHA-256 checksum.
     * @param {string} segmentPath - Path to `.wal` segment file
     * @param {string} expectedSha256 - Expected lowercase hex SHA-256 digest
     * @returns {Promise<{ sha256: string, sizeBytes: number }>}
     */
    static async verifySegment(segmentPath, expectedSha256) {
        const { sha256, sizeBytes } = await computeFileSha256(segmentPath);
        if (sha256 !== expectedSha256) {
            throw new Error(
                `WAL archive segment checksum mismatch for ${segmentPath}: expected ${expectedSha256}, got ${sha256}`
            );
        }
        return { sha256, sizeBytes };
    }
}
