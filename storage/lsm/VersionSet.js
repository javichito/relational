import fs from 'node:fs/promises';
import path from 'path';
import Mutex from '../../utils/Mutex.js';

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
 * Fsync a directory handle so file renames and creations survive power loss.
 * @param {string} dirPath - Directory path to sync
 */
export async function fsyncDirectory(dirPath) {
    let dirHandle = null;
    try {
        dirHandle = await fs.open(dirPath, 'r');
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
     */
    constructor(directory, options = {}) {
        this.directory = directory;
        this.manifestPath = path.join(directory, MANIFEST_FILENAME);
        this.compactThreshold = options.compactThreshold ?? DEFAULT_COMPACT_THRESHOLD;
        this.nextSstId = 1;
        this.nextBlobId = 1;
        /** @type {Set<number>} */
        this.liveIds = new Set();
        /** @type {Set<number>} */
        this.liveBlobIds = new Set();
        this.hasManifest = false;
        this.editCount = 0;
        /** @type {fs.FileHandle|null} */
        this._handle = null;
        this._mutex = new Mutex();
    }

    /**
     * Open and replay `LSM_MANIFEST` if present, cleaning up any leftover `.tmp` file.
     */
    async open() {
        await fs.mkdir(this.directory, { recursive: true });

        // Discard any incomplete manifest compaction artifact left by a prior crash
        await fs.unlink(`${this.manifestPath}.tmp`).catch(() => {});

        let existed = false;
        try {
            const stat = await fs.stat(this.manifestPath);
            existed = stat.size > 0;
        } catch (err) {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        }

        this._handle = await fs.open(this.manifestPath, 'a+');
        this.liveIds.clear();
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
     */
    async adoptLegacyFiles(ids, blobIds = []) {
        await this._mutex.runExclusive(async () => {
            for (const id of ids) {
                this.liveIds.add(id);
                this.advanceNextId(id);
            }
            for (const blobId of blobIds) {
                this.liveBlobIds.add(blobId);
                this.advanceNextBlobId(blobId);
            }
            const edit = {
                type: 'SNAPSHOT',
                nextSstId: this.nextSstId,
                nextBlobId: this.nextBlobId,
                files: this.getLiveIdsSortedDesc(),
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
     */
    async recordAdd(id, blobId = null) {
        await this._mutex.runExclusive(async () => {
            this.liveIds.add(id);
            this.advanceNextId(id);
            const hasBlob = Number.isSafeInteger(blobId) && blobId > 0;
            if (hasBlob) {
                this.liveBlobIds.add(blobId);
                this.advanceNextBlobId(blobId);
            }
            const edit = {
                type: 'ADD',
                id,
                nextSstId: this.nextSstId,
                nextBlobId: this.nextBlobId,
                ...(hasBlob ? { blobId } : {})
            };
            await this._appendUnlocked(edit);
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
     */
    async recordCompaction(addedIds, deletedIds, addedBlobIds = [], deletedBlobIds = []) {
        await this._mutex.runExclusive(async () => {
            for (const id of deletedIds) {
                this.liveIds.delete(id);
                this.advanceNextId(id);
            }
            for (const id of addedIds) {
                this.liveIds.add(id);
                this.advanceNextId(id);
            }
            for (const blobId of deletedBlobIds) {
                this.liveBlobIds.delete(blobId);
                this.advanceNextBlobId(blobId);
            }
            for (const blobId of addedBlobIds) {
                this.liveBlobIds.add(blobId);
                this.advanceNextBlobId(blobId);
            }
            const edit = {
                type: 'COMPACT',
                added: addedIds,
                deleted: deletedIds,
                addedBlobs: addedBlobIds,
                deletedBlobs: deletedBlobIds,
                nextSstId: this.nextSstId,
                nextBlobId: this.nextBlobId
            };
            await this._appendUnlocked(edit);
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
                this.liveBlobIds.clear();
                if (Array.isArray(edit.files)) {
                    for (const id of edit.files) {
                        if (Number.isSafeInteger(id) && id > 0) {
                            this.liveIds.add(id);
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
                            this.advanceNextId(id);
                        }
                    }
                }
                if (Array.isArray(edit.added)) {
                    for (const id of edit.added) {
                        if (Number.isSafeInteger(id) && id > 0) {
                            this.liveIds.add(id);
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

    async _appendUnlocked(edit) {
        if (!this._handle) {
            throw new Error(`Cannot append to closed LSM_MANIFEST in ${this.directory}`);
        }
        const payload = Buffer.from(JSON.stringify(edit) + '\n', 'utf8');
        let written = 0;
        while (written < payload.length) {
            // eslint-disable-next-line no-await-in-loop
            const { bytesWritten } = await this._handle.write(payload, written, payload.length - written);
            if (bytesWritten === 0) {
                throw new Error(`Short write to LSM_MANIFEST in ${this.directory}`);
            }
            written += bytesWritten;
        }
        await this._handle.sync();
        this.editCount += 1;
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
        const snapshot = {
            type: 'SNAPSHOT',
            nextSstId: this.nextSstId,
            nextBlobId: this.nextBlobId,
            files: this.getLiveIdsSortedDesc(),
            blobs: this.getLiveBlobIdsSortedDesc()
        };
        const payload = Buffer.from(JSON.stringify(snapshot) + '\n', 'utf8');

        let tmpHandle = null;
        try {
            tmpHandle = await fs.open(tmpPath, 'w');
            let written = 0;
            while (written < payload.length) {
                // eslint-disable-next-line no-await-in-loop
                const { bytesWritten } = await tmpHandle.write(payload, written, payload.length - written);
                if (bytesWritten === 0) {
                    throw new Error(`Short write to ${tmpPath}`);
                }
                written += bytesWritten;
            }
            await tmpHandle.sync();
            await tmpHandle.close();
            tmpHandle = null;
        } catch (err) {
            if (tmpHandle) {
                await tmpHandle.close().catch(() => {});
            }
            await fs.unlink(tmpPath).catch(() => {});
            throw err;
        }

        // Close the existing handle before atomic rename so Windows/POSIX stay consistent,
        // and always reopen in finally so subsequent appends never see a null handle.
        const prevHandle = this._handle;
        await prevHandle.close();
        this._handle = null;
        try {
            await fs.rename(tmpPath, this.manifestPath);
            await fsyncDirectory(this.directory);
            this.editCount = 1;
        } finally {
            this._handle = await fs.open(this.manifestPath, 'a+');
        }
    }
}
