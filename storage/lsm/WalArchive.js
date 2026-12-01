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
export const DDL_ARCHIVE_FILENAME = 'DDL_ARCHIVE.jsonl';
export const CLUSTER_ARCHIVE_DIRNAME = '_cluster';
export const CLUSTER_DDL_ARCHIVE_FILENAME = 'CLUSTER_DDL_ARCHIVE.jsonl';

const clusterArchiveStateByRoot = new Map();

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
 * Format a numeric archive sequence into its companion catalog manifest snapshot filename.
 * @param {number} seq - Positive integer archive sequence number
 * @returns {string}
 */
export function formatWalManifestFilename(seq) {
    return `${String(seq).padStart(8, '0')}.manifest`;
}

/**
 * Compute deterministic SHA-256 hex digest over the JSON representation of `payload`.
 * @param {Object} payload - Serializable object
 * @returns {string}
 */
function computeJsonSha256(payload) {
    return crypto.createHash('sha256').update(JSON.stringify(payload), 'utf8').digest('hex');
}

/**
 * Read and optionally verify a JSONL DDL archive file (`DDL_ARCHIVE.jsonl` or `CLUSTER_DDL_ARCHIVE.jsonl`).
 * @param {string} filePath - JSONL file path
 * @param {Object} options
 * @param {boolean} options.verify - Throw on malformed lines or SHA-256 mismatch when true
 * @param {(parsed: Object) => Object} options.buildCanonicalPayload - Extracts canonical payload for hashing
 * @returns {Promise<Array<Object>>}
 */
async function readDdlJsonl(filePath, { verify, buildCanonicalPayload }) {
    let content;
    try {
        content = await fs.readFile(filePath, 'utf8');
    } catch (err) {
        if (err.code === 'ENOENT') {
            return [];
        }
        throw err;
    }

    const entries = [];
    const lines = content.split('\n');
    for (let i = 0; i < lines.length; i++) {
        const line = lines[i].trim();
        if (!line) continue;
        let parsed;
        try {
            parsed = JSON.parse(line);
        } catch (err) {
            if (verify) {
                throw new Error(`Corrupt DDL archive entry in ${filePath} at line ${i + 1}: ${err.message}`, { cause: err });
            }
            console.error(`WalArchive: skipping malformed DDL archive line in ${filePath}`);
            continue;
        }

        if (!parsed || !Number.isSafeInteger(parsed.seq) || parsed.seq <= 0 || !parsed.edit || typeof parsed.edit !== 'object') {
            if (verify) {
                throw new Error(`Invalid DDL archive entry in ${filePath} at line ${i + 1}`);
            }
            continue;
        }

        if (verify) {
            const expectedHash = computeJsonSha256(buildCanonicalPayload(parsed));
            if (typeof parsed.sha256 !== 'string' || parsed.sha256 !== expectedHash) {
                throw new Error(
                    `DDL archive checksum mismatch in ${filePath} at seq ${parsed.seq}: expected ${parsed.sha256}, got ${expectedHash}`
                );
            }
        }
        entries.push(parsed);
    }

    return entries.sort((a, b) => a.seq - b.seq);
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
        this.ddlArchivePath = path.join(this.dbArchiveDir, DDL_ARCHIVE_FILENAME);
        this.archiveCommand = options.archiveCommand || null;
        this.commandTimeoutMs = options.commandTimeoutMs ?? 60_000;
        this.lastArchivedSeq = 0;
        this.nextSeq = 1;
        this.lastDdlSeq = 0;
        this.nextDdlSeq = 1;
        this._lastDdlTimeMs = 0;
        this._mutex = new Mutex();
        this._ddlMutex = new Mutex();
    }

    /**
     * Initialize the per-database archive directory and load sequence state from `ARCHIVE_INDEX.jsonl`
     * and `DDL_ARCHIVE.jsonl`.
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

        const ddlEntries = await WalArchive.readDdlArchive(this.archiveRootDir, this.databaseName, { verify: false });
        let maxDdlSeq = 0;
        let maxDdlTimeMs = 0;
        for (const entry of ddlEntries) {
            if (Number.isSafeInteger(entry.seq) && entry.seq > maxDdlSeq) {
                maxDdlSeq = entry.seq;
            }
            if (Number.isFinite(entry.timeMs) && entry.timeMs > maxDdlTimeMs) {
                maxDdlTimeMs = entry.timeMs;
            }
        }
        this.lastDdlSeq = maxDdlSeq;
        this.nextDdlSeq = maxDdlSeq + 1;
        this._lastDdlTimeMs = maxDdlTimeMs;
    }

    /**
     * Return the highest archived DDL sequence number for this database, or `0` if none.
     * @returns {number}
     */
    getLastDdlSeq() {
        return this.lastDdlSeq;
    }

    /**
     * Append and durably fsync a database-local catalog DDL edit tagged with its MVCC watermark
     * and monotonic wall-clock timestamp so PITR can replay post-backup schema/index changes.
     * @param {Object} edit - Catalog `MANIFEST` edit object
     * @param {Object} [metadata]
     * @param {number} [metadata.afterTxId=0] - Highest committed/pending MVCC txId preceding this DDL
     * @param {number} [metadata.timeMs] - Wall-clock timestamp (ms)
     * @returns {Promise<Object>}
     */
    async archiveDdlEdit(edit, metadata = {}) {
        return this._ddlMutex.runExclusive(async () => {
            await fs.mkdir(this.dbArchiveDir, { recursive: true });
            const seq = this.nextDdlSeq;
            const afterTxId = Number.isSafeInteger(metadata.afterTxId) && metadata.afterTxId >= 0
                ? metadata.afterTxId
                : 0;
            const rawTimeMs = Number.isFinite(metadata.timeMs) ? metadata.timeMs : Date.now();
            const timeMs = Math.max(this._lastDdlTimeMs, rawTimeMs);
            const payload = { seq, afterTxId, timeMs, edit };
            const sha256 = computeJsonSha256(payload);
            const record = { ...payload, sha256 };

            const handle = await fs.open(this.ddlArchivePath, 'a+');
            try {
                await handle.writeFile(`${JSON.stringify(record)}\n`, 'utf8');
                await handle.sync();
            } finally {
                await handle.close();
            }
            await fsyncDirectory(this.dbArchiveDir);

            this.lastDdlSeq = seq;
            this.nextDdlSeq = seq + 1;
            this._lastDdlTimeMs = timeMs;
            return record;
        });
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
            const manifestFilename = formatWalManifestFilename(seq);
            const destPath = path.join(this.dbArchiveDir, filename);
            const metaPath = path.join(this.dbArchiveDir, metaFilename);
            const manifestPath = path.join(this.dbArchiveDir, manifestFilename);

            const { sha256, sizeBytes } = await copyFileAtomicWithSha256(sourceWalPath, destPath);
            const archivedAtMs = Date.now();
            const archivedAt = new Date(archivedAtMs).toISOString();

            let catalogManifestMeta = {};
            let wroteManifest = false;
            try {
                if (metadata.catalogManifestBytes !== undefined && metadata.catalogManifestBytes !== null) {
                    const manifestHash = await writeFileAtomicWithSha256(manifestPath, metadata.catalogManifestBytes);
                    wroteManifest = true;
                    catalogManifestMeta = {
                        catalogManifestFile: manifestFilename,
                        catalogManifestSha256: manifestHash.sha256,
                        catalogManifestSizeBytes: manifestHash.sizeBytes
                    };
                }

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
                    maxCommitTimeMs: metadata.maxCommitTimeMs ?? null,
                    ...catalogManifestMeta
                };

                const sidecar = {
                    ...indexEntry,
                    txCommitTimes: Array.isArray(metadata.txCommitTimes) ? metadata.txCommitTimes : []
                };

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

                this.lastArchivedSeq = seq;
                this.nextSeq = seq + 1;
                return {
                    ...indexEntry,
                    filePath: destPath
                };
            } catch (err) {
                await fs.unlink(destPath).catch(() => {});
                await fs.unlink(metaPath).catch(() => {});
                if (wroteManifest) {
                    await fs.unlink(manifestPath).catch(() => {});
                }
                throw new Error(`WAL archive failed for segment ${filename}: ${err.message}`, { cause: err });
            }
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

    /**
     * Read and optionally verify per-database DDL archive entries (`DDL_ARCHIVE.jsonl`).
     * @param {string} archiveRootDir - Root WAL archive directory
     * @param {string} [databaseName='relational'] - Database name
     * @param {Object} [options]
     * @param {boolean} [options.verify=true] - Throw on malformed lines or SHA-256 mismatch
     * @returns {Promise<Array<Object>>}
     */
    static async readDdlArchive(archiveRootDir, databaseName = 'relational', options = {}) {
        const verify = options.verify !== false;
        const ddlPath = path.join(path.resolve(archiveRootDir), databaseName, DDL_ARCHIVE_FILENAME);
        return readDdlJsonl(ddlPath, {
            verify,
            buildCanonicalPayload: (parsed) => ({
                seq: parsed.seq,
                afterTxId: parsed.afterTxId,
                timeMs: parsed.timeMs,
                edit: parsed.edit
            })
        });
    }

    /**
     * Append and durably fsync a cluster-level `DATABASES_MANIFEST` edit (roles, role grants, databases)
     * into `<archiveRootDir>/_cluster/CLUSTER_DDL_ARCHIVE.jsonl`.
     * @param {string} archiveRootDir - Root WAL archive directory
     * @param {Object} edit - Cluster manifest edit record
     * @param {Object} [metadata]
     * @param {number} [metadata.timeMs] - Wall-clock timestamp (ms)
     * @param {Object<string, number>} [metadata.dbWatermarks={}] - Per-database MVCC watermark at edit time
     * @returns {Promise<Object>}
     */
    static async archiveClusterDdlEdit(archiveRootDir, edit, metadata = {}) {
        const resolvedRoot = path.resolve(archiveRootDir);
        let state = clusterArchiveStateByRoot.get(resolvedRoot);
        if (!state) {
            state = {
                mutex: new Mutex(),
                initialized: false,
                nextSeq: 1,
                lastTimeMs: 0
            };
            clusterArchiveStateByRoot.set(resolvedRoot, state);
        }

        return state.mutex.runExclusive(async () => {
            const clusterDir = path.join(resolvedRoot, CLUSTER_ARCHIVE_DIRNAME);
            const clusterDdlPath = path.join(clusterDir, CLUSTER_DDL_ARCHIVE_FILENAME);
            await fs.mkdir(clusterDir, { recursive: true });

            if (!state.initialized) {
                const existing = await WalArchive.readClusterDdlArchive(resolvedRoot, { verify: false });
                let maxSeq = 0;
                let maxTimeMs = 0;
                for (const item of existing) {
                    if (item.seq > maxSeq) maxSeq = item.seq;
                    if (Number.isFinite(item.timeMs) && item.timeMs > maxTimeMs) maxTimeMs = item.timeMs;
                }
                state.nextSeq = maxSeq + 1;
                state.lastTimeMs = maxTimeMs;
                state.initialized = true;
            } else {
                // Handle test/admin teardown and recreation at the same archive directory path
                try {
                    await fs.stat(clusterDdlPath);
                } catch (err) {
                    if (err.code === 'ENOENT') {
                        state.nextSeq = 1;
                        state.lastTimeMs = 0;
                    } else {
                        throw err;
                    }
                }
            }

            const seq = state.nextSeq;
            const rawTimeMs = Number.isFinite(metadata.timeMs) ? metadata.timeMs : Date.now();
            const timeMs = Math.max(state.lastTimeMs, rawTimeMs);
            const dbWatermarks = metadata.dbWatermarks && typeof metadata.dbWatermarks === 'object'
                ? { ...metadata.dbWatermarks }
                : {};
            const payload = { seq, timeMs, dbWatermarks, edit };
            const sha256 = computeJsonSha256(payload);
            const record = { ...payload, sha256 };

            const handle = await fs.open(clusterDdlPath, 'a+');
            try {
                await handle.writeFile(`${JSON.stringify(record)}\n`, 'utf8');
                await handle.sync();
            } finally {
                await handle.close();
            }
            await fsyncDirectory(clusterDir);

            state.nextSeq = seq + 1;
            state.lastTimeMs = timeMs;
            return record;
        });
    }

    /**
     * Read and optionally verify cluster-level DDL archive entries (`CLUSTER_DDL_ARCHIVE.jsonl`).
     * @param {string} archiveRootDir - Root WAL archive directory
     * @param {Object} [options]
     * @param {boolean} [options.verify=true] - Throw on malformed lines or SHA-256 mismatch
     * @returns {Promise<Array<Object>>}
     */
    static async readClusterDdlArchive(archiveRootDir, options = {}) {
        const verify = options.verify !== false;
        const clusterDdlPath = path.join(
            path.resolve(archiveRootDir),
            CLUSTER_ARCHIVE_DIRNAME,
            CLUSTER_DDL_ARCHIVE_FILENAME
        );
        return readDdlJsonl(clusterDdlPath, {
            verify,
            buildCanonicalPayload: (parsed) => ({
                seq: parsed.seq,
                timeMs: parsed.timeMs,
                dbWatermarks: parsed.dbWatermarks ?? {},
                edit: parsed.edit
            })
        });
    }

    /**
     * Return the highest archived cluster DDL sequence number under `archiveRootDir`, or `0` if none.
     * @param {string} archiveRootDir - Root WAL archive directory
     * @returns {Promise<number>}
     */
    static async getLastClusterDdlSeq(archiveRootDir) {
        const entries = await WalArchive.readClusterDdlArchive(archiveRootDir, { verify: false });
        let maxSeq = 0;
        for (const entry of entries) {
            if (entry.seq > maxSeq) {
                maxSeq = entry.seq;
            }
        }
        return maxSeq;
    }
}
