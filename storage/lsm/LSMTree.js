import fs from 'node:fs/promises';
import path from 'path';
import { fileURLToPath } from 'url';
import { MemTable } from './MemTable.js';
import { Wal } from './Wal.js';
import { SSTableBuilder } from './SSTableBuilder.js';
import { SSTable } from './SSTable.js';
import { Merger } from './Merger.js';
import { VersionSet, formatSstFilename, parseSstId } from './VersionSet.js';
import { decodeVersionedKey, isMvccTombstone, buildVersionScanRange } from './mvccUtils.js';

const MEMTABLE_THRESHOLD = 4 * 1024 * 1024; // 4MB flush threshold
export const MAX_IMMUTABLE_MEMTABLES = 4;

/**
 * Log-Structured Merge-Tree storage engine with double-buffered immutable memtables,
 * crash-safe LSM_MANIFEST tracking, atomic SSTable creation, and ref-counted compaction.
 */
export class LSMTree {
    /**
     * @param {string} directory - Storage directory for this LSM tree
     * @param {Object} [options]
     * @param {boolean} [options.externalWal=false] - True when managed by UnifiedWal instead of standalone memtable.log
     * @param {number} [options.manifestCompactThreshold] - Optional edit threshold for compacting LSM_MANIFEST
     * @param {(() => number|null)|null} [options.getSafeGcTs=null] - Optional MVCC safe garbage-collection watermark provider
     */
    constructor(directory, options = {}) {
        this.directory = directory;
        this.useExternalWal = Boolean(options.externalWal);
        /** @type {import('./UnifiedWal.js').UnifiedWal|null} */
        this.externalWal = null;
        /** @type {(() => number|null)|null} */
        this.getSafeGcTs = typeof options.getSafeGcTs === 'function' ? options.getSafeGcTs : null;
        this._standaloneWal = this.useExternalWal ? null : new Wal(directory);
        this.activeMemtable = this._createActiveMemtable();
        /** @type {MemTable[]} Ordered oldest (index 0) to newest (last) */
        this.immutableMemtables = [];
        this._immutableWaiters = [];
        /** @type {SSTable[]} Ordered newest (index 0) to oldest (last) */
        this.sstables = [];
        this.versionSet = new VersionSet(directory, {
            compactThreshold: options.manifestCompactThreshold
        });
        this.flushing = false;
        this.compacting = false;
        this.activeWorker = null;
        this._flushLoopPromise = null;
        this._compactionPromise = null;
        /** @type {Set<{ sst: SSTable, promise: Promise<void> }>} */
        this._pendingDeletions = new Set();
        this._inFlightWrites = 0;
        this.replayedLocalWalPath = null;
        this.closed = false;
    }

    /**
     * Backward-compatible alias for the active mutable memtable.
     * @returns {MemTable}
     */
    get memtable() {
        return this.activeMemtable;
    }

    /**
     * Next numeric SSTable ID to allocate.
     * @returns {number}
     */
    get nextSstId() {
        return this.versionSet.nextSstId;
    }

    /**
     * @param {number} value
     */
    set nextSstId(value) {
        this.versionSet.nextSstId = value;
    }

    _createActiveMemtable() {
        if (this.useExternalWal || !this._standaloneWal) {
            return new MemTable(this.directory, { disableWal: true });
        }
        return new MemTable(this.directory, { wal: this._standaloneWal });
    }

    /**
     * Configure or clear the MVCC safe GC watermark provider used during compaction.
     * @param {(() => number|null)|null} provider
     */
    setSafeGcTsProvider(provider) {
        this.getSafeGcTs = typeof provider === 'function' ? provider : null;
    }

    /**
     * Attach or detach a UnifiedWal coordinator for this LSM tree.
     * When attached, standalone `memtable.log` writes are disabled while preserving any
     * pre-registration local WAL entries until the affected memtable flushes to an SSTable.
     * @param {import('./UnifiedWal.js').UnifiedWal|null} unifiedWal
     */
    setExternalWal(unifiedWal) {
        if (!unifiedWal) {
            this.externalWal = null;
            return;
        }

        this.externalWal = unifiedWal;
        this.useExternalWal = true;

        if (this._standaloneWal) {
            const oldWal = this._standaloneWal;
            this._standaloneWal = null;

            if (!this.activeMemtable.isEmpty() || this.immutableMemtables.length === 0) {
                this.activeMemtable.disableLocalWal(oldWal);
                for (const imm of this.immutableMemtables) {
                    imm.disableLocalWal();
                }
            } else {
                this.activeMemtable.disableLocalWal();
                for (let i = 0; i < this.immutableMemtables.length - 1; i++) {
                    this.immutableMemtables[i].disableLocalWal();
                }
                // Retain the local WAL on the newest immutable memtable so it is only truncated
                // after all previously written memtables have flushed to SSTables.
                this.immutableMemtables[this.immutableMemtables.length - 1].disableLocalWal(oldWal);
            }
        } else {
            this.activeMemtable.disableLocalWal();
            for (const imm of this.immutableMemtables) {
                imm.disableLocalWal();
            }
        }
    }

    /**
     * Open the LSM directory, replay `LSM_MANIFEST`, clean up orphaned/temp files,
     * open live SSTables in descending numeric ID order, and replay standalone WAL if enabled.
     */
    async open() {
        await fs.mkdir(this.directory, { recursive: true });
        this.closed = false;

        try {
            await this.versionSet.open();

            const dirEntries = await fs.readdir(this.directory);
            const diskSstFiles = new Map();

            for (const file of dirEntries) {
                if (file.endsWith('.sst.tmp')) {
                    // Clean up partial SSTable artifacts left behind by an interrupted build
                    // eslint-disable-next-line no-await-in-loop
                    await fs.unlink(path.join(this.directory, file)).catch(() => {});
                    continue;
                }
                const id = parseSstId(file);
                if (id !== null) {
                    diskSstFiles.set(id, file);
                }
            }

            if (this.versionSet.hasManifest) {
                const liveIds = this.versionSet.getLiveIdsSortedDesc();
                const liveIdSet = new Set(liveIds);

                for (const id of liveIds) {
                    const filename = diskSstFiles.get(id) ?? formatSstFilename(id);
                    const sst = new SSTable(path.join(this.directory, filename), id);
                    // eslint-disable-next-line no-await-in-loop
                    await sst.open();
                    this.sstables.push(sst);
                }

                // Unlink any `.sst` file not present in LSM_MANIFEST (orphaned flush or pre-crash compacted file)
                for (const [id, filename] of diskSstFiles) {
                    if (!liveIdSet.has(id)) {
                        // eslint-disable-next-line no-await-in-loop
                        await fs.unlink(path.join(this.directory, filename)).catch(() => {});
                    }
                }
            } else {
                // Backward compatibility: adopt pre-existing `.sst` files sorted numerically descending
                const sortedEntries = [...diskSstFiles.entries()].sort((a, b) => b[0] - a[0]);
                const adoptedIds = [];

                for (const [id, filename] of sortedEntries) {
                    const sst = new SSTable(path.join(this.directory, filename), id);
                    // eslint-disable-next-line no-await-in-loop
                    await sst.open();
                    this.sstables.push(sst);
                    adoptedIds.push(id);
                }

                if (adoptedIds.length > 0) {
                    await this.versionSet.adoptLegacyFiles(adoptedIds);
                }
            }

            if (!this.useExternalWal && this._standaloneWal) {
                await this._standaloneWal.open();
                await this.activeMemtable.init();
                this.replayedLocalWalPath = path.resolve(this._standaloneWal.path);
            }
        } catch (err) {
            await this.close().catch(() => {});
            throw err;
        }
    }

    /**
     * Wait until immutable memtable queue depth drops below `MAX_IMMUTABLE_MEMTABLES`.
     */
    async waitForWriteCapacity() {
        while (this.immutableMemtables.length >= MAX_IMMUTABLE_MEMTABLES) {
            if (!this._flushLoopPromise) {
                // eslint-disable-next-line no-await-in-loop
                await this._ensureFlushLoop();
            } else {
                // eslint-disable-next-line no-await-in-loop
                await new Promise((resolve) => {
                    this._immutableWaiters.push(resolve);
                });
            }
        }
    }

    _notifyImmutableWaiters() {
        if (this._immutableWaiters.length === 0) {
            return;
        }
        const waiters = this._immutableWaiters;
        this._immutableWaiters = [];
        for (const resolve of waiters) {
            resolve();
        }
    }

    /**
     * Synchronously freeze the active memtable (if non-empty), enqueue it as immutable,
     * and swap in a fresh mutable active memtable so concurrent writes never race with flushing.
     * @returns {MemTable|null} The frozen memtable, or null if active memtable was empty
     */
    freezeActiveMemtable() {
        if (this.activeMemtable.isEmpty()) {
            return null;
        }
        const frozen = this.activeMemtable;
        frozen.freeze();
        this.immutableMemtables.push(frozen);
        this.activeMemtable = this._createActiveMemtable();
        return frozen;
    }

    /**
     * Synchronously apply entries already durably written to an external UnifiedWal.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     */
    applyExternalBatchSync(entries) {
        this.activeMemtable.applyBatch(entries);
    }

    /**
     * Insert or update a key/value pair.
     * @param {string} key
     * @param {any} value
     */
    async put(key, value) {
        await this.waitForWriteCapacity();
        this._inFlightWrites += 1;
        try {
            // Log to standalone WAL before mutating activeMemtable so a concurrent freeze
            // cannot invalidate the target memtable while awaiting disk sync.
            if (!this.useExternalWal && this._standaloneWal) {
                await this._standaloneWal.append({ type: 'put', key, value });
            }
            this.activeMemtable.applyPut(key, value);
        } finally {
            this._inFlightWrites -= 1;
        }
        await this.checkFlush();
    }

    /**
     * Write a delete tombstone for `key`.
     * @param {string} key
     */
    async delete(key) {
        await this.waitForWriteCapacity();
        this._inFlightWrites += 1;
        try {
            if (!this.useExternalWal && this._standaloneWal) {
                await this._standaloneWal.append({ type: 'del', key, value: null });
            }
            this.activeMemtable.applyDelete(key);
        } finally {
            this._inFlightWrites -= 1;
        }
        await this.checkFlush();
    }

    /**
     * Apply an atomic batch of put/del entries.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     */
    async batch(entries) {
        if (!entries || entries.length === 0) return;
        await this.waitForWriteCapacity();
        this._inFlightWrites += 1;
        try {
            if (!this.useExternalWal && this._standaloneWal) {
                await this._standaloneWal.appendBatch(entries);
            }
            this.activeMemtable.applyBatch(entries);
        } finally {
            this._inFlightWrites -= 1;
        }
        await this.checkFlush();
    }

    /**
     * Point-lookup a key across activeMemtable, immutableMemtables (newest to oldest),
     * and ref-counted SSTables (newest to oldest).
     * @param {string} key
     * @returns {Promise<any>} The stored value, or null if absent or deleted
     */
    async get(key) {
        const activeVal = this.activeMemtable.get(key);
        if (activeVal !== undefined) {
            if (activeVal && activeVal._type === 'DEL') return null;
            return activeVal;
        }

        for (let i = this.immutableMemtables.length - 1; i >= 0; i--) {
            const immVal = this.immutableMemtables[i].get(key);
            if (immVal !== undefined) {
                if (immVal && immVal._type === 'DEL') return null;
                return immVal;
            }
        }

        const sstableSnapshot = [...this.sstables];
        for (const sst of sstableSnapshot) {
            sst.acquire();
        }

        try {
            for (const sst of sstableSnapshot) {
                // eslint-disable-next-line no-await-in-loop
                const val = await sst.get(key);
                if (val !== undefined) {
                    if (val && val._type === 'DEL') return null;
                    return val;
                }
            }
            return null;
        } finally {
            for (const sst of sstableSnapshot) {
                sst.release();
            }
        }
    }

    /**
     * Freeze the active memtable and flush to disk if its approximate size exceeds the threshold.
     */
    async checkFlush() {
        if (this.activeMemtable.size < MEMTABLE_THRESHOLD) {
            return;
        }
        if (this.immutableMemtables.length >= MAX_IMMUTABLE_MEMTABLES) {
            await this.waitForWriteCapacity();
        }
        if (this.activeMemtable.size >= MEMTABLE_THRESHOLD) {
            this.freezeActiveMemtable();
        }
        if (this.immutableMemtables.length > 0) {
            await this._ensureFlushLoop();
        }
    }

    _ensureFlushLoop() {
        if (this._flushLoopPromise) {
            return this._flushLoopPromise;
        }

        this.flushing = true;
        this._flushLoopPromise = (async () => {
            try {
                while (this.immutableMemtables.length > 0) {
                    // Always flush oldest immutable memtable first so higher SSTable IDs remain strictly newer
                    const target = this.immutableMemtables[0];
                    // eslint-disable-next-line no-await-in-loop
                    await this._flushSingleImmutable(target);
                }
            } finally {
                this.flushing = false;
                this._flushLoopPromise = null;
                this._notifyImmutableWaiters();
            }

            if (this.immutableMemtables.length > 0) {
                return this._ensureFlushLoop();
            }
        })();

        return this._flushLoopPromise;
    }

    async _flushSingleImmutable(frozenMemtable) {
        const id = this.versionSet.allocateId();
        const filename = formatSstFilename(id);
        const sstPath = path.join(this.directory, filename);

        await SSTableBuilder.build(frozenMemtable.iterator(), sstPath);

        try {
            await this.versionSet.recordAdd(id);
        } catch (err) {
            await fs.unlink(sstPath).catch(() => {});
            throw err;
        }

        const sst = new SSTable(sstPath, id);
        await sst.open();

        // Publish SSTable before removing the frozen memtable so concurrent reads never see a gap
        this.sstables.unshift(sst);
        if (this.sstables.length > 1 && this.sstables[0].id < this.sstables[1].id) {
            this.sstables.sort((a, b) => b.id - a.id);
        }

        const idx = this.immutableMemtables.indexOf(frozenMemtable);
        if (idx !== -1) {
            this.immutableMemtables.splice(idx, 1);
        }
        this._notifyImmutableWaiters();

        if (frozenMemtable.pendingLocalWal) {
            await frozenMemtable.truncateAndClosePendingLocalWal();
        } else if (!this.useExternalWal && this._standaloneWal) {
            await this._maybeTruncateStandaloneWal();
        }

        this.triggerCompaction();
    }

    async _maybeTruncateStandaloneWal() {
        if (this.useExternalWal || !this._standaloneWal) {
            return;
        }
        // Only truncate standalone memtable.log when zero unflushed entries exist anywhere
        await this._standaloneWal.truncateIf(
            () => this.immutableMemtables.length === 0 && this.activeMemtable.isEmpty() && this._inFlightWrites === 0
        );
    }

    /**
     * Flush only this LSM tree's active and immutable memtables to SSTables.
     * Never truncates an external UnifiedWal.
     */
    async flushLocal() {
        if (this.immutableMemtables.length >= MAX_IMMUTABLE_MEMTABLES) {
            await this.waitForWriteCapacity();
        }
        this.freezeActiveMemtable();
        if (this.immutableMemtables.length > 0) {
            await this._ensureFlushLoop();
        }
        if (this.activeMemtable.isEmpty() && this.immutableMemtables.length === 0) {
            if (this.activeMemtable.pendingLocalWal) {
                await this.activeMemtable.truncateAndClosePendingLocalWal();
            } else {
                await this._maybeTruncateStandaloneWal();
            }
        }
    }

    /**
     * Force a checkpoint. When managed by an open UnifiedWal, delegates to `checkpointAll()`
     * so all registered LSMs flush before `unified.log` is truncated.
     */
    async checkpoint() {
        if (this.externalWal && this.externalWal.state === 'OPEN') {
            await this.externalWal.checkpointAll();
            return;
        }
        await this.flushLocal();
    }

    /**
     * Flush this individual LSM's memtables to disk (used by UnifiedWal coordination).
     */
    async flush() {
        await this.flushLocal();
    }

    /**
     * Trigger asynchronous background major compaction when L0 SSTable count reaches threshold.
     */
    triggerCompaction() {
        if (this.closed || this.compacting || this.sstables.length < 5) {
            return;
        }
        this._startCompaction(5, true).catch((err) => {
            console.error('Background compaction error:', err);
        });
    }

    /**
     * Run a major compaction merging all current SSTables into a single SSTable.
     * If compaction is already running, awaits it and propagates any error cleanly.
     * When an MVCC GC watermark provider is configured, allows compacting even a single SSTable
     * so released snapshots can reclaim superseded versions and MVCC tombstones.
     */
    async compact() {
        if (this.closed) {
            throw new Error('Cannot compact a closed LSMTree');
        }
        if (this._compactionPromise) {
            await this._compactionPromise;
            if (this.sstables.length < 2) {
                return;
            }
        }
        const minTables = this.getSafeGcTs ? 1 : 2;
        if (this.sstables.length < minTables) {
            return;
        }
        await this._startCompaction(minTables, false);
    }

    _startCompaction(minTables, allowRetrigger) {
        this.compacting = true;

        this._compactionPromise = (async () => {
            let shouldRetrigger = false;

            try {
                // Wait for any in-flight flush to finish publishing before allocating a compaction ID
                // so every SSTable created after compaction strictly has a higher numeric ID.
                if (this._flushLoopPromise) {
                    await this._flushLoopPromise;
                }

                if (this.closed || this.sstables.length < minTables) {
                    return;
                }

                const tablesToCompact = [...this.sstables];
                const files = tablesToCompact.map(t => t.filePath);
                const deletedIds = tablesToCompact.map(t => t.id);
                const id = this.versionSet.allocateId();
                const filename = formatSstFilename(id);
                const output = path.join(this.directory, filename);
                const safeGcTs = this.getSafeGcTs ? this.getSafeGcTs() : null;

                await this._runCompactionWorker(files, output, safeGcTs);

                if (this.closed) {
                    await fs.unlink(output).catch(() => {});
                    return;
                }

                const newSst = new SSTable(output, id);
                try {
                    await newSst.open();
                } catch (err) {
                    await fs.unlink(output).catch(() => {});
                    throw err;
                }

                try {
                    // Persist COMPACT edit in LSM_MANIFEST before retiring or unlinking old SSTables
                    await this.versionSet.recordCompaction([id], deletedIds);
                } catch (err) {
                    await newSst.close().catch(() => {});
                    await fs.unlink(output).catch(() => {});
                    throw err;
                }

                const compactedSet = new Set(tablesToCompact);
                this.sstables = this.sstables.filter(t => !compactedSet.has(t));
                this.sstables.push(newSst);
                this.sstables.sort((a, b) => b.id - a.id);

                // Retire old SSTables via ref-counting so active readers never hit EBADF
                const immediateCleanups = [];
                for (const oldSst of tablesToCompact) {
                    const deletionPromise = oldSst.markForDeletion();
                    if (oldSst.refCount === 0) {
                        immediateCleanups.push(deletionPromise);
                    } else {
                        const entry = { sst: oldSst, promise: deletionPromise };
                        this._pendingDeletions.add(entry);
                        deletionPromise.finally(() => {
                            this._pendingDeletions.delete(entry);
                        });
                    }
                }
                if (immediateCleanups.length > 0) {
                    await Promise.all(immediateCleanups);
                }

                shouldRetrigger = allowRetrigger && !this.closed && this.sstables.length >= 5;
            } finally {
                this.compacting = false;
                this.activeWorker = null;
                this._compactionPromise = null;
            }

            if (shouldRetrigger) {
                this.triggerCompaction();
            }
        })();

        return this._compactionPromise;
    }

    async _runCompactionWorker(files, output, safeGcTs = null) {
        let Worker;
        try {
            ({ Worker } = await import('worker_threads'));
        } catch (err) {
            throw new Error(`Failed to load worker_threads for compaction: ${err.message}`);
        }

        const __dirname = path.dirname(fileURLToPath(import.meta.url));
        const workerPath = path.join(__dirname, 'compactionWorker.js');

        return new Promise((resolve, reject) => {
            let worker;
            try {
                worker = new Worker(workerPath);
            } catch (err) {
                reject(err);
                return;
            }

            this.activeWorker = worker;
            let settled = false;

            const finish = (err) => {
                if (settled) return;
                settled = true;
                if (this.activeWorker === worker) {
                    this.activeWorker = null;
                }
                worker.terminate().catch(() => {}).finally(() => {
                    if (err) {
                        reject(err);
                    } else {
                        resolve();
                    }
                });
            };

            worker.on('message', (msg) => {
                if (msg && msg.status === 'done') {
                    finish(null);
                } else {
                    finish(new Error(msg?.error || 'Compaction worker failed'));
                }
            });

            worker.on('error', (err) => {
                finish(err);
            });

            worker.on('exit', (code) => {
                if (!settled && code !== 0) {
                    finish(new Error(`Compaction worker exited unexpectedly with code ${code}`));
                } else if (!settled) {
                    finish(new Error('Compaction worker exited before reporting completion'));
                }
            });

            worker.postMessage({ files, output, safeGcTs });
        });
    }

    /**
     * Merge-scan raw entries in `[startKey, endKey)` across activeMemtable, immutableMemtables
     * (newest to oldest), and ref-counted SSTables (newest to oldest) without MVCC decoding.
     * Used by DROP TABLE/SCHEMA cleanup and as the substrate for MVCC versioned scans.
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     * @yields {{ key: string, value: any }}
     */
    async *scanRaw(startKey, endKey) {
        // Snapshot all storage layers and acquire SSTable refs synchronously before any await
        // so concurrent flushes or compactions cannot cause visibility gaps or EBADF.
        const activeSnapshot = this.activeMemtable;
        const immutableSnapshot = [...this.immutableMemtables];
        const sstableSnapshot = [...this.sstables];

        for (const sst of sstableSnapshot) {
            sst.acquire();
        }

        try {
            const iterators = [];
            let priority = 0;

            iterators.push({
                id: priority++,
                iter: activeSnapshot.iterator(startKey, endKey),
                next: null
            });

            for (let i = immutableSnapshot.length - 1; i >= 0; i--) {
                iterators.push({
                    id: priority++,
                    iter: immutableSnapshot[i].iterator(startKey, endKey),
                    next: null
                });
            }

            for (const sst of sstableSnapshot) {
                iterators.push({
                    id: priority++,
                    iter: sst.iterator(startKey, endKey),
                    next: null
                });
            }

            for (const it of iterators) {
                // eslint-disable-next-line no-await-in-loop
                const res = await it.iter.next();
                if (!res.done) it.next = res.value;
            }

            yield* Merger.merge(iterators);
        } finally {
            for (const sst of sstableSnapshot) {
                sst.release();
            }
        }
    }

    /**
     * Merge-scan `[startKey, endKey)` across activeMemtable, immutableMemtables (newest to oldest),
     * and ref-counted SSTables (newest to oldest).
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     * @yields {{ key: string, value: any }}
     */
    async *scan(startKey, endKey) {
        yield* this.scanRaw(startKey, endKey);
    }

    /**
     * MVCC point-lookup for `logicalKey` visible at `readTs`.
     * Scans only the tight range `[logicalKey, logicalKey + "\x01")` so lookup stays O(log N) per level.
     * Returns `{ value, txId }` for the newest version with `txId <= readTs`, or `null` if absent
     * or if the newest visible version is an MVCC tombstone.
     * @param {string} logicalKey - Unversioned logical key
     * @param {number} [readTs=Infinity] - Snapshot read timestamp
     * @returns {Promise<{ value: any, txId: number }|null>}
     */
    async getVersionedWithMeta(logicalKey, readTs = Infinity) {
        const { startKey, endKey } = buildVersionScanRange(logicalKey);
        let legacyEntry = null;

        for await (const entry of this.scanRaw(startKey, endKey)) {
            const { logicalKey: entryLogicalKey, txId, isVersioned } = decodeVersionedKey(entry.key);
            if (entryLogicalKey !== logicalKey) {
                continue;
            }

            if (!isVersioned) {
                // Legacy unversioned entries carry txId = 0 and sort ahead of versioned entries;
                // retain as fallback until we verify no newer visible version shadows it.
                if (0 <= readTs) {
                    legacyEntry = { value: entry.value, txId: 0 };
                }
            } else if (txId <= readTs) {
                // Versioned keys sort strictly newest-first, so the first visible match is authoritative
                if (isMvccTombstone(entry.value)) {
                    return null;
                }
                return { value: entry.value, txId };
            }
        }

        if (legacyEntry && !isMvccTombstone(legacyEntry.value)) {
            return legacyEntry;
        }
        return null;
    }

    /**
     * MVCC point-lookup returning only the visible value at `readTs`, or `null` if absent/deleted.
     * @param {string} logicalKey - Unversioned logical key
     * @param {number} [readTs=Infinity] - Snapshot read timestamp
     * @returns {Promise<any>}
     */
    async getVersioned(logicalKey, readTs = Infinity) {
        const result = await this.getVersionedWithMeta(logicalKey, readTs);
        return result ? result.value : null;
    }

    /**
     * Single-pass MVCC merge-scan over `[startKey, endKey)` visible at `readTs`.
     * Yields `{ key: logicalKey, value, txId }` in strictly ascending `logicalKey` order
     * for each key whose newest visible version (`txId <= readTs`) is not an MVCC tombstone.
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     * @param {number} [readTs=Infinity] - Snapshot read timestamp
     * @yields {{ key: string, value: any, txId: number }}
     */
    async *scanVersioned(startKey, endKey, readTs = Infinity) {
        let currentLogicalKey = null;
        let legacyEntry = null;
        let selectedEntry = null;

        const resolveCurrent = () => {
            const winner = selectedEntry ?? legacyEntry;
            if (winner && !isMvccTombstone(winner.value)) {
                return { key: currentLogicalKey, value: winner.value, txId: winner.txId };
            }
            return null;
        };

        for await (const entry of this.scanRaw(startKey, endKey)) {
            const { logicalKey, txId, isVersioned } = decodeVersionedKey(entry.key);

            if (logicalKey !== currentLogicalKey) {
                if (currentLogicalKey !== null) {
                    const resolved = resolveCurrent();
                    if (resolved) yield resolved;
                }
                currentLogicalKey = logicalKey;
                legacyEntry = null;
                selectedEntry = null;
            }

            if (!isVersioned) {
                if (0 <= readTs) {
                    legacyEntry = { value: entry.value, txId: 0 };
                }
            } else if (selectedEntry === null && txId <= readTs) {
                selectedEntry = { value: entry.value, txId };
            }
        }

        if (currentLogicalKey !== null) {
            const resolved = resolveCurrent();
            if (resolved) yield resolved;
        }
    }

    /**
     * Close all file handles, stop background compaction, and release manifest resources.
     */
    async close() {
        this.closed = true;

        if (this.activeWorker) {
            await this.activeWorker.terminate().catch(() => {});
            this.activeWorker = null;
        }
        if (this._compactionPromise) {
            await this._compactionPromise.catch(() => {});
        }
        if (this._flushLoopPromise) {
            await this._flushLoopPromise.catch(() => {});
        }

        const readyDeletions = [...this._pendingDeletions].filter(e => e.sst.refCount === 0);
        if (readyDeletions.length > 0) {
            await Promise.allSettled(readyDeletions.map(e => e.promise));
        }

        await this.activeMemtable.close();
        for (const imm of this.immutableMemtables) {
            // eslint-disable-next-line no-await-in-loop
            await imm.close();
        }
        if (this._standaloneWal) {
            await this._standaloneWal.close();
            this._standaloneWal = null;
        }

        for (const sst of this.sstables) {
            // eslint-disable-next-line no-await-in-loop
            await sst.close();
        }
        this.sstables = [];

        for (const entry of this._pendingDeletions) {
            // eslint-disable-next-line no-await-in-loop
            await entry.sst.close().catch(() => {});
        }
        this._pendingDeletions.clear();

        await this.versionSet.close();
    }
}
