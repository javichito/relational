import path from 'path';
import Mutex from '../../utils/Mutex.js';
import { defaultRealEnv } from '../../utils/env/index.js';

export const MANIFEST_FILENAME = 'LSM_MANIFEST';
const DEFAULT_COMPACT_THRESHOLD = 200;

/**
 * Format a numeric SSTable ID into its canonical filename (zero-padded to at least 6 digits).
 * Numeric comparison must still be used for ordering so IDs >= 1,000,000 sort correctly.
 * @param {number} id - Positive integer SSTable ID
 * @returns {string}
 */
export function formatSstFilename(id) {
    return `${String(id).padStart(6, '0')}.sst`;
}

/**
 * Extract the numeric SSTable ID from a filename like `000042.sst` or `1000000.sst`.
 * Returns null if the filename does not match the numeric `.sst` naming format.
 * @param {string} filename - Basename of a file in the LSM directory
 * @returns {number|null}
 */
export function parseSstId(filename) {
    const match = /^(\d+)\.sst$/.exec(filename);
    if (!match) {
        return null;
    }
    const parsed = Number(match[1]);
    return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : null;
}

/**
 * Write an entire Buffer to an open FileHandle, looping across POSIX short writes.
 * @param {fs.FileHandle} fd - Open writable FileHandle
 * @param {Buffer} buf - Buffer to write completely
 * @param {string} [context='file'] - Diagnostic label for error messages
 */
export async function writeAll(fd, buf, context = 'file') {
    let written = 0;
    while (written < buf.length) {
        // eslint-disable-next-line no-await-in-loop
        const { bytesWritten } = await fd.write(buf, written, buf.length - written);
        if (bytesWritten === 0) {
            throw new Error(`Short write (0 bytes) while writing ${context}`);
        }
        written += bytesWritten;
    }
}

/**
 * Fsync a directory handle so file renames and creations survive power loss.
 * @param {string} dirPath - Directory path to sync
 * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [env=defaultRealEnv] - Runtime environment
 */
export async function fsyncDirectory(dirPath, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    let dirHandle = null;
    try {
        dirHandle = await runtime.fs.open(dirPath, 'r');
        await dirHandle.sync();
    } catch (err) {
        // Ignore platform-specific error codes where directory fsync is unsupported
        if (err.code !== 'EINVAL' && err.code !== 'EPERM' && err.code !== 'EISDIR' && err.code !== 'EBADF') {
            throw err;
        }
    } finally {
        if (dirHandle) {
            await dirHandle.close();
        }
    }
}

/**
 * Crash-safe append-only JSONL manifest (`LSM_MANIFEST`) tracking the authoritative
 * set of live SSTable IDs and monotonic `nextSstId` for a single LSM directory.
 */
export class VersionSet {
    /**
     * @param {string} directory - LSM data directory
     * @param {Object} [options]
     * @param {number} [options.compactThreshold=200] - Manifest edits before rewriting a compact snapshot
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(directory, options = {}) {
        this.directory = directory;
        this.env = options.env || defaultRealEnv;
        this.manifestPath = path.join(directory, MANIFEST_FILENAME);
        this.compactThreshold = options.compactThreshold ?? DEFAULT_COMPACT_THRESHOLD;
        this.nextSstId = 1;
        this.nextBlobId = 1;
        /** @type {Set<number>} */
        this.liveIds = new Set();
        /** @type {Map<number, { id: number, level: number, fileSize: number, minKey: string|null, maxKey: string|null }>} */
        this.fileMeta = new Map();
        /** @type {Set<number>} */
        this.liveBlobIds = new Set();
        this.hasManifest = false;
        this.editCount = 0;
        /** @type {import('node:fs/promises').FileHandle|null} */
        this._handle = null;
        this._durableSize = 0;
        this._dirtyTailOffset = null;
        this._mutex = new Mutex();
    }

    /**
     * Open and replay `LSM_MANIFEST` if present, cleaning up any leftover `.tmp` file.
     */
    async open() {
        await this.env.fs.mkdir(this.directory, { recursive: true });

        // Discard any incomplete manifest compaction artifact left by a prior crash
        await this.env.fs.unlink(`${this.manifestPath}.tmp`).catch(() => {});

        let fileExisted = false;
        let existed = false;
        try {
            const stat = await this.env.fs.stat(this.manifestPath);
            fileExisted = true;
            existed = stat.size > 0;
        } catch (err) {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        }

        this._handle = await this.env.fs.open(this.manifestPath, 'a+');
        if (!fileExisted) {
            await fsyncDirectory(this.directory, this.env);
        }
        const handleStat = await this._handle.stat();
        this._durableSize = handleStat.size;
        this._dirtyTailOffset = null;
        this.liveIds.clear();
        this.fileMeta.clear();
        this.liveBlobIds.clear();
        this.nextSstId = 1;
        this.nextBlobId = 1;
        this.editCount = 0;
        this.hasManifest = false;

        if (existed) {
            const content = await this._handle.readFile('utf8');
            const lines = content.split('\n');
            let appliedAny = false;
            let hadMalformed = false;

            for (const rawLine of lines) {
                const line = rawLine.trim();
                if (!line) continue;
                try {
                    const edit = JSON.parse(line);
                    this._applyEdit(edit);
                    this.editCount += 1;
                    appliedAny = true;
                } catch {
                    // Skip truncated/corrupt tail lines written during a crash
                    hadMalformed = true;
                    console.error(`VersionSet: skipping malformed LSM_MANIFEST line in ${this.directory}`);
                }
            }

            this.hasManifest = appliedAny;

            // Rewrite into a clean snapshot when a partial/corrupt tail was skipped so future
            // appends cannot concatenate onto an unterminated corrupt line.
            if (appliedAny && (hadMalformed || !content.endsWith('\n'))) {
                await this._compactUnlocked();
            }
        }
    }

    /**
     * Allocate the next monotonically increasing numeric SSTable ID.
     * @returns {number}
     */
    allocateId() {
        const id = this.nextSstId;
        this.nextSstId += 1;
        return id;
    }

    /**
     * Advance `nextSstId` past the given ID so existing files are never overwritten.
     * @param {number} id
     */
    advanceNextId(id) {
        if (Number.isSafeInteger(id) && id >= this.nextSstId) {
            this.nextSstId = id + 1;
        }
    }

    _normalizeBlobBytes(rawBlobBytes) {
        if (!rawBlobBytes || typeof rawBlobBytes !== 'object' || Array.isArray(rawBlobBytes)) {
            return null;
        }
        const normalized = {};
        for (const [bIdStr, bytes] of Object.entries(rawBlobBytes)) {
            const bId = Number(bIdStr);
            if (Number.isSafeInteger(bId) && bId > 0 && Number.isFinite(bytes) && bytes > 0) {
                normalized[bId] = Math.trunc(bytes);
            }
        }
        return normalized;
    }

    _normalizeMeta(id, rawMeta = null) {
        const level = Number.isInteger(rawMeta?.level) && rawMeta.level >= 0 ? rawMeta.level : 0;
        const fileSize = Number.isFinite(rawMeta?.fileSize) && rawMeta.fileSize >= 0 ? rawMeta.fileSize : 0;
        const minKey = typeof rawMeta?.minKey === 'string' ? rawMeta.minKey : null;
        const maxKey = typeof rawMeta?.maxKey === 'string' ? rawMeta.maxKey : null;
        const blobBytes = this._normalizeBlobBytes(rawMeta?.blobBytes);
        return { id, level, fileSize, minKey, maxKey, blobBytes };
    }

    _serializeMeta(meta) {
        const out = {
            id: meta.id,
            level: meta.level,
            fileSize: meta.fileSize,
            minKey: meta.minKey,
            maxKey: meta.maxKey
        };
        if (meta.blobBytes) {
            out.blobBytes = meta.blobBytes;
        }
        return out;
    }

    /**
     * Return tracked metadata (`level`, `fileSize`, `minKey`, `maxKey`) for a live SSTable ID.
     * @param {number} id
     * @returns {{ id: number, level: number, fileSize: number, minKey: string|null, maxKey: string|null }|null}
     */
    getFileMeta(id) {
        return this.fileMeta.get(id) ?? null;
    }

    /**
     * Return the tracked compaction level (`0..N-1`) for a live SSTable ID.
     * @param {number} id
     * @returns {number}
     */
    getFileLevel(id) {
        return this.fileMeta.get(id)?.level ?? 0;
    }

    /**
     * Partition live SSTable IDs by compaction level (`0..maxLevels-1`).
     * L0 IDs are sorted numerically descending (newest first); L1+ IDs preserve manifest order
     * (sorted ascending by `minKey` once SSTables are opened).
     * @param {number} [maxLevels=7]
     * @returns {number[][]}
     */
    getLiveIdsByLevel(maxLevels = 7) {
        const levels = Array.from({ length: maxLevels }, () => []);
        for (const id of this.liveIds) {
            const rawLevel = this.getFileLevel(id);
            const lvl = Math.min(maxLevels - 1, Math.max(0, rawLevel));
            levels[lvl].push(id);
        }
        levels[0].sort((a, b) => b - a);
        return levels;
    }

    /**
     * Return all live SSTable IDs sorted numerically descending (newest first).
     * @returns {number[]}
     */
    getLiveIdsSortedDesc() {
        return [...this.liveIds].sort((a, b) => b - a);
    }

    /**
     * Allocate the next monotonically increasing numeric `.blob` file ID.
     * @returns {number}
     */
    allocateBlobId() {
        const id = this.nextBlobId;
        this.nextBlobId += 1;
        return id;
    }

    /**
     * Advance `nextBlobId` past the given ID so existing `.blob` files are never overwritten.
     * @param {number} id
     */
    advanceNextBlobId(id) {
        if (Number.isSafeInteger(id) && id >= this.nextBlobId) {
            this.nextBlobId = id + 1;
        }
    }

    /**
     * Return all live `.blob` IDs sorted numerically descending (newest first).
     * @returns {number[]}
     */
    getLiveBlobIdsSortedDesc() {
        return [...this.liveBlobIds].sort((a, b) => b - a);
    }

    /**
     * Adopt pre-existing `.sst` (and optional `.blob`) files from a legacy directory that had no `LSM_MANIFEST`.
     * @param {number[]} ids - Live SSTable IDs discovered on disk
     * @param {number[]} [blobIds=[]] - Live `.blob` file IDs discovered on disk
     * @param {Array<Object>} [filesMeta=[]] - Optional per-file metadata matching `ids`
     */
    async adoptLegacyFiles(ids, blobIds = [], filesMeta = []) {
        await this._mutex.runExclusive(async () => {
            for (let i = 0; i < ids.length; i++) {
                const id = ids[i];
                this.liveIds.add(id);
                this.fileMeta.set(id, this._normalizeMeta(id, filesMeta[i]));
                this.advanceNextId(id);
            }
            for (const blobId of blobIds) {
                this.liveBlobIds.add(blobId);
                this.advanceNextBlobId(blobId);
            }
            const sortedIds = this.getLiveIdsSortedDesc();
            const edit = {
                type: 'SNAPSHOT',
                nextSstId: this.nextSstId,
                nextBlobId: this.nextBlobId,
                files: sortedIds,
                filesMeta: sortedIds.map((id) => this._serializeMeta(this._normalizeMeta(id, this.fileMeta.get(id)))),
                blobs: this.getLiveBlobIdsSortedDesc()
            };
            await this._appendUnlocked(edit);
            this.hasManifest = true;
        });
    }

    /**
     * Durably record a newly flushed SSTable (and optional `.blob` file) in `LSM_MANIFEST`.
     * Must be called after the SSTable and BlobFile are atomically renamed and before they are published.
     * @param {number} id - Newly flushed SSTable ID
     * @param {number|null} [blobId=null] - Newly created `.blob` file ID, if any
     * @param {Object|null} [meta=null] - Optional `{ level, fileSize, minKey, maxKey }` metadata
     */
    async recordAdd(id, blobId = null, meta = null) {
        await this._mutex.runExclusive(async () => {
            const prevLiveIds = new Set(this.liveIds);
            const prevFileMeta = new Map(this.fileMeta);
            const prevLiveBlobIds = new Set(this.liveBlobIds);
            const prevNextSstId = this.nextSstId;
            const prevNextBlobId = this.nextBlobId;
            const prevHasManifest = this.hasManifest;

            this.liveIds.add(id);
            const normalized = this._normalizeMeta(id, meta);
            this.fileMeta.set(id, normalized);
            this.advanceNextId(id);
            const hasBlob = Number.isSafeInteger(blobId) && blobId > 0;
            if (hasBlob) {
                this.liveBlobIds.add(blobId);
                this.advanceNextBlobId(blobId);
            }
            const edit = {
                type: 'ADD',
                ...this._serializeMeta(normalized),
                nextSstId: this.nextSstId,
                nextBlobId: this.nextBlobId,
                ...(hasBlob ? { blobId } : {})
            };
            try {
                await this._appendUnlocked(edit);
            } catch (err) {
                this.liveIds = prevLiveIds;
                this.fileMeta = prevFileMeta;
                this.liveBlobIds = prevLiveBlobIds;
                this.nextSstId = prevNextSstId;
                this.nextBlobId = prevNextBlobId;
                this.hasManifest = prevHasManifest;
                throw err;
            }
            this.hasManifest = true;
            await this._maybeCompactUnlocked();
        });
    }

    /**
     * Durably record a compaction edit (added + deleted SSTables and `.blob` files) in `LSM_MANIFEST`.
     * Must be called before retiring or unlinking any replaced files.
     * @param {number[]} addedIds - Newly produced SSTable IDs
     * @param {number[]} deletedIds - Replaced SSTable IDs
     * @param {number[]} [addedBlobIds=[]] - Newly produced `.blob` IDs
     * @param {number[]} [deletedBlobIds=[]] - Retired `.blob` IDs with zero live references
     * @param {Array<Object>} [addedMeta=[]] - Optional per-file metadata matching `addedIds`
     */
    async recordCompaction(addedIds, deletedIds, addedBlobIds = [], deletedBlobIds = [], addedMeta = []) {
        await this._mutex.runExclusive(async () => {
            const prevLiveIds = new Set(this.liveIds);
            const prevFileMeta = new Map(this.fileMeta);
            const prevLiveBlobIds = new Set(this.liveBlobIds);
            const prevNextSstId = this.nextSstId;
            const prevNextBlobId = this.nextBlobId;
            const prevHasManifest = this.hasManifest;

            for (const id of deletedIds) {
                this.liveIds.delete(id);
                this.fileMeta.delete(id);
                this.advanceNextId(id);
            }
            const metaById = new Map();
            for (const m of addedMeta) {
                if (m && Number.isSafeInteger(m.id)) {
                    metaById.set(m.id, m);
                }
            }
            for (const blobId of deletedBlobIds) {
                this.liveBlobIds.delete(blobId);
                this.advanceNextBlobId(blobId);
            }
            for (const blobId of addedBlobIds) {
                this.liveBlobIds.add(blobId);
                this.advanceNextBlobId(blobId);
            }
            const persistedMeta = [];
            for (let i = 0; i < addedIds.length; i++) {
                const id = addedIds[i];
                const rawMeta = metaById.get(id) ?? addedMeta[i] ?? null;
                const normalized = this._normalizeMeta(id, rawMeta);
                this.liveIds.add(id);
                this.fileMeta.set(id, normalized);
                this.advanceNextId(id);
                persistedMeta.push(this._serializeMeta(normalized));
            }
            const edit = {
                type: 'COMPACT',
                added: addedIds,
                addedMeta: persistedMeta,
                deleted: deletedIds,
                addedBlobs: addedBlobIds,
                deletedBlobs: deletedBlobIds,
                nextSstId: this.nextSstId,
                nextBlobId: this.nextBlobId
            };
            try {
                await this._appendUnlocked(edit);
            } catch (err) {
                this.liveIds = prevLiveIds;
                this.fileMeta = prevFileMeta;
                this.liveBlobIds = prevLiveBlobIds;
                this.nextSstId = prevNextSstId;
                this.nextBlobId = prevNextBlobId;
                this.hasManifest = prevHasManifest;
                throw err;
            }
            this.hasManifest = true;
            await this._maybeCompactUnlocked();
        });
    }

    /**
     * Rewrite `LSM_MANIFEST` into a single atomic snapshot record.
     */
    async compactManifest() {
        await this._mutex.runExclusive(async () => {
            await this._compactUnlocked();
        });
    }

    /**
     * Close the manifest file handle.
     */
    async close() {
        await this._mutex.runExclusive(async () => {
            if (this._handle) {
                await this._handle.close();
                this._handle = null;
            }
        });
    }

    _applyEdit(edit) {
        if (!edit || typeof edit !== 'object') {
            return;
        }
        switch (edit.type) {
            case 'SNAPSHOT': {
                this.liveIds.clear();
                this.fileMeta.clear();
                this.liveBlobIds.clear();
                const metaById = new Map();
                if (Array.isArray(edit.filesMeta)) {
                    for (const m of edit.filesMeta) {
                        if (m && Number.isSafeInteger(m.id) && m.id > 0) {
                            metaById.set(m.id, m);
                        }
                    }
                }
                if (Array.isArray(edit.files)) {
                    for (const id of edit.files) {
                        if (Number.isSafeInteger(id) && id > 0) {
                            this.liveIds.add(id);
                            this.fileMeta.set(id, this._normalizeMeta(id, metaById.get(id)));
                            this.advanceNextId(id);
                        }
                    }
                }
                if (Array.isArray(edit.blobs)) {
                    for (const blobId of edit.blobs) {
                        if (Number.isSafeInteger(blobId) && blobId > 0) {
                            this.liveBlobIds.add(blobId);
                            this.advanceNextBlobId(blobId);
                        }
                    }
                }
                if (Number.isSafeInteger(edit.nextSstId) && edit.nextSstId > this.nextSstId) {
                    this.nextSstId = edit.nextSstId;
                }
                if (Number.isSafeInteger(edit.nextBlobId) && edit.nextBlobId > this.nextBlobId) {
                    this.nextBlobId = edit.nextBlobId;
                }
                break;
            }
            case 'ADD':
            case 'ADD_SSTABLE': {
                if (Number.isSafeInteger(edit.id) && edit.id > 0) {
                    this.liveIds.add(edit.id);
                    this.fileMeta.set(edit.id, this._normalizeMeta(edit.id, edit));
                    this.advanceNextId(edit.id);
                }
                if (Number.isSafeInteger(edit.blobId) && edit.blobId > 0) {
                    this.liveBlobIds.add(edit.blobId);
                    this.advanceNextBlobId(edit.blobId);
                }
                if (Number.isSafeInteger(edit.nextSstId) && edit.nextSstId > this.nextSstId) {
                    this.nextSstId = edit.nextSstId;
                }
                if (Number.isSafeInteger(edit.nextBlobId) && edit.nextBlobId > this.nextBlobId) {
                    this.nextBlobId = edit.nextBlobId;
                }
                break;
            }
            case 'COMPACT': {
                if (Array.isArray(edit.deleted)) {
                    for (const id of edit.deleted) {
                        if (Number.isSafeInteger(id) && id > 0) {
                            this.liveIds.delete(id);
                            this.fileMeta.delete(id);
                            this.advanceNextId(id);
                        }
                    }
                }
                const compactMetaById = new Map();
                if (Array.isArray(edit.addedMeta)) {
                    for (const m of edit.addedMeta) {
                        if (m && Number.isSafeInteger(m.id) && m.id > 0) {
                            compactMetaById.set(m.id, m);
                        }
                    }
                }
                if (Array.isArray(edit.added)) {
                    for (let i = 0; i < edit.added.length; i++) {
                        const id = edit.added[i];
                        if (Number.isSafeInteger(id) && id > 0) {
                            const rawMeta = compactMetaById.get(id) ?? edit.addedMeta?.[i] ?? null;
                            this.liveIds.add(id);
                            this.fileMeta.set(id, this._normalizeMeta(id, rawMeta));
                            this.advanceNextId(id);
                        }
                    }
                }
                if (Array.isArray(edit.deletedBlobs)) {
                    for (const blobId of edit.deletedBlobs) {
                        if (Number.isSafeInteger(blobId) && blobId > 0) {
                            this.liveBlobIds.delete(blobId);
                            this.advanceNextBlobId(blobId);
                        }
                    }
                }
                if (Array.isArray(edit.addedBlobs)) {
                    for (const blobId of edit.addedBlobs) {
                        if (Number.isSafeInteger(blobId) && blobId > 0) {
                            this.liveBlobIds.add(blobId);
                            this.advanceNextBlobId(blobId);
                        }
                    }
                }
                if (Number.isSafeInteger(edit.nextSstId) && edit.nextSstId > this.nextSstId) {
                    this.nextSstId = edit.nextSstId;
                }
                if (Number.isSafeInteger(edit.nextBlobId) && edit.nextBlobId > this.nextBlobId) {
                    this.nextBlobId = edit.nextBlobId;
                }
                break;
            }
        }
    }

    async _rewindDirtyTailUnlocked() {
        if (this._dirtyTailOffset === null) {
            return;
        }
        const targetOffset = this._dirtyTailOffset;
        if (!this._handle) {
            this._handle = await this.env.fs.open(this.manifestPath, 'a+');
        }
        await this._handle.truncate(targetOffset);
        await this._handle.sync();
        const prevHandle = this._handle;
        this._handle = null;
        await prevHandle.close();
        this._handle = await this.env.fs.open(this.manifestPath, 'a+');
        this._dirtyTailOffset = null;
    }

    async _appendUnlocked(edit) {
        if (!this._handle) {
            throw new Error(`Cannot append to closed LSM_MANIFEST in ${this.directory}`);
        }
        if (this._dirtyTailOffset !== null) {
            await this._rewindDirtyTailUnlocked();
        }
        const payload = Buffer.from(JSON.stringify(edit) + '\n', 'utf8');
        try {
            await writeAll(this._handle, payload, `LSM_MANIFEST in ${this.directory}`);
            await this._handle.sync();
            this._durableSize += payload.length;
            this.editCount += 1;
        } catch (err) {
            if (this._dirtyTailOffset === null) {
                this._dirtyTailOffset = this._durableSize;
            }
            await this._rewindDirtyTailUnlocked().catch(() => {});
            throw err;
        }
    }

    async _maybeCompactUnlocked() {
        if (this.editCount >= this.compactThreshold) {
            await this._compactUnlocked();
        }
    }

    async _compactUnlocked() {
        if (!this._handle) {
            return;
        }

        const tmpPath = `${this.manifestPath}.tmp`;
        const sortedIds = this.getLiveIdsSortedDesc();
        const snapshot = {
            type: 'SNAPSHOT',
            nextSstId: this.nextSstId,
            nextBlobId: this.nextBlobId,
            files: sortedIds,
            filesMeta: sortedIds.map((id) => this._serializeMeta(this._normalizeMeta(id, this.fileMeta.get(id)))),
            blobs: this.getLiveBlobIdsSortedDesc()
        };
        const payload = Buffer.from(JSON.stringify(snapshot) + '\n', 'utf8');

        let tmpHandle = null;
        try {
            tmpHandle = await this.env.fs.open(tmpPath, 'w');
            await writeAll(tmpHandle, payload, tmpPath);
            await tmpHandle.sync();
            await tmpHandle.close();
            tmpHandle = null;
        } catch (err) {
            if (tmpHandle) {
                await tmpHandle.close().catch(() => {});
            }
            await this.env.fs.unlink(tmpPath).catch(() => {});
            throw err;
        }

        // Close the existing handle before atomic rename so Windows/POSIX stay consistent,
        // and always reopen in finally so subsequent appends never see a null handle.
        const prevHandle = this._handle;
        await prevHandle.close();
        this._handle = null;
        try {
            await this.env.fs.rename(tmpPath, this.manifestPath);
            await fsyncDirectory(this.directory, this.env);
            this.editCount = 1;
            this._durableSize = payload.length;
            this._dirtyTailOffset = null;
        } finally {
            this._handle = await this.env.fs.open(this.manifestPath, 'a+');
        }
    }
}
