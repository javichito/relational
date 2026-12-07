import fs from 'fs';
import os from 'node:os';
import path from 'node:path';
import readline from 'readline';
import { isProcessAlive } from '../../utils/DataDirLock.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { parseTempFileLimitBytes } from '../../execution-engine/GucRegistry.js';
import {
    isDecimal,
    isTemporal,
    isUuid,
    isBytea,
    isJsonOrJsonb,
    isArrayValue,
    isEnumValue,
    toStorageRow,
    fromStorageRow,
    toStorageValue,
    fromStorageValue
} from '../../execution-engine/ValueUtils.js';

export const SPILL_WRITE_FLUSH_BYTES = 16 * 1024;
export const SPILL_OWNER_FILENAME = '.owner.json';
export const DEFAULT_SPILL_MAX_AGE_MS = 60 * 60 * 1000;
export const SPILL_DIR_PREFIXES = Object.freeze([
    'relational-hashjoin-',
    'relational-hashsemijoin-',
    'relational-hashantijoin-',
    'relational-sort-',
    'relational-agg-',
    'relational-distinct-',
    'relational-mergejoin-',
    'relational-setop-',
    'relational-copy-'
]);

/**
 * Approximates in-memory heap footprint of a runtime SQL value, row, or group entry in bytes
 * for `work_mem` spill threshold tracking.
 *
 * @param {*} val - Runtime SQL value, flat row array, group object, or joined row object
 * @returns {number} Estimated size in bytes
 */
export function estimateValueBytes(val) {
    if (val === null || val === undefined || typeof val === 'boolean' || typeof val === 'number') {
        return 8;
    }
    if (typeof val === 'bigint') {
        return 24;
    }
    if (typeof val === 'string') {
        return 32 + val.length * 2;
    }
    if (isDecimal(val) || isTemporal(val)) {
        return 64 + String(val).length * 2;
    }
    if (Array.isArray(val)) {
        let bytes = 48;
        for (let i = 0; i < val.length; i++) {
            bytes += estimateValueBytes(val[i]);
        }
        if (val._meta) {
            bytes += 64 + String(val._meta.key || '').length * 2;
        }
        return bytes;
    }
    if (val instanceof Set) {
        let bytes = 48;
        for (const item of val) {
            bytes += 16 + estimateValueBytes(item);
        }
        return bytes;
    }
    if (val instanceof Map) {
        let bytes = 64;
        for (const [k, v] of val.entries()) {
            bytes += 32 + estimateValueBytes(k) + estimateValueBytes(v);
        }
        return bytes;
    }
    if (typeof val === 'object') {
        let bytes = 64;
        for (const [k, v] of Object.entries(val)) {
            bytes += k.length * 2 + estimateValueBytes(v);
        }
        return bytes;
    }
    return 16;
}

/**
 * Deterministic 32-bit FNV-1a partition hash mapping a canonical serialized key to `[0, numPartitions)`.
 * An optional non-zero `seed` salts the basis for recursive re-partitioning of skewed buckets.
 *
 * @param {string} key - Canonical serialized partition key
 * @param {number} numPartitions - Number of spill partitions
 * @param {number} [seed=0] - Optional recursion salt seed
 * @returns {number} Partition index
 */
export function hashPartitionIndex(key, numPartitions, seed = 0) {
    let hash = 0x811c9dc5;
    if (seed !== 0) {
        hash = Math.imul(hash ^ (seed * 0x9e3779b1), 0x01000193) >>> 0;
    }
    for (let i = 0; i < key.length; i++) {
        hash ^= key.charCodeAt(i);
        hash = Math.imul(hash, 0x01000193);
    }
    if (seed !== 0) {
        hash ^= hash >>> 16;
        hash = Math.imul(hash, 0x85ebca6b);
        hash ^= hash >>> 13;
    }
    return (hash >>> 0) % numPartitions;
}

/**
 * Resolves the active `temp_file_limit` byte ceiling from execution context or GUC registry.
 * Returns `-1` when unlimited.
 *
 * @param {Object|null|undefined} ctx - Execution context or object containing `tempFileLimitBytes` / `tempFileLimit` / `gucs`
 * @returns {number} Byte limit (`>= 0`) or `-1` for unlimited
 */
export function resolveTempFileLimitBytes(ctx) {
    if (!ctx) return -1;
    if (typeof ctx.tempFileLimitBytes === 'number') {
        return Number.isFinite(ctx.tempFileLimitBytes) && ctx.tempFileLimitBytes >= 0
            ? Math.floor(ctx.tempFileLimitBytes)
            : -1;
    }
    const raw = ctx.tempFileLimit ?? ctx.gucs?.getOrNull?.('temp_file_limit');
    return parseTempFileLimitBytes(raw);
}

/**
 * Shared byte budget tracking active temporary spill file space across all `SpillFileWriter`
 * instances belonging to an operator or query, enforcing `temp_file_limit` (SQLSTATE `53400`).
 */
export class SpillBudget {
    /**
     * @param {number} [limitBytes=-1] - Maximum active temporary file bytes (`-1` = unlimited)
     */
    constructor(limitBytes = -1) {
        this.limitBytes = (typeof limitBytes === 'number' && Number.isFinite(limitBytes) && limitBytes >= 0)
            ? Math.floor(limitBytes)
            : -1;
        this.usedBytes = 0;
    }

    /**
     * Reserve `deltaBytes` against the active budget, throwing SQLSTATE `53400` if exceeded.
     * @param {number} deltaBytes - Encoded bytes about to be spilled
     */
    consume(deltaBytes) {
        if (deltaBytes <= 0) return;
        const next = this.usedBytes + deltaBytes;
        if (this.limitBytes >= 0 && next > this.limitBytes) {
            throw new ValidationError('temporary file size exceeds temp_file_limit', '53400');
        }
        this.usedBytes = next;
    }

    /**
     * Release bytes back to the budget after an intermediate temporary file is unlinked.
     * @param {number} deltaBytes - Reclaimed bytes
     */
    release(deltaBytes) {
        if (deltaBytes <= 0) return;
        this.usedBytes = Math.max(0, this.usedBytes - deltaBytes);
    }
}

/**
 * Create a `SpillBudget` initialized from execution context `temp_file_limit`.
 * @param {Object|null|undefined} ctx - Execution context
 * @returns {SpillBudget}
 */
export function createSpillBudget(ctx) {
    return new SpillBudget(resolveTempFileLimitBytes(ctx));
}

/**
 * Losslessly encodes a runtime value or row container (`Array`, `_projected` wrapper,
 * `isGroup` object, joined row object, or scalar) into a JSON-safe payload preserving
 * BigInt, Decimal, temporal wrappers, and base-table `_meta` row-lock metadata.
 *
 * @param {*} val - Runtime row or value
 * @returns {Object} JSON-safe encoded payload
 */
export function serializeSpillValue(val) {
    if (Array.isArray(val)) {
        return {
            kind: 'array',
            values: toStorageRow(val),
            meta: val._meta ? { key: val._meta.key, txId: val._meta.txId } : null
        };
    }
    if (
        val &&
        typeof val === 'object' &&
        !isDecimal(val) &&
        !isTemporal(val) &&
        !isUuid(val) &&
        !isBytea(val) &&
        !isJsonOrJsonb(val) &&
        !isEnumValue(val) &&
        !isArrayValue(val)
    ) {
        if (Object.hasOwn(val, '_windowRow') && val._windowRow) {
            return {
                kind: 'window',
                baseRow: serializeSpillValue(val.baseRow),
                windowResults: val._windowResults instanceof Map
                    ? Array.from(val._windowResults.entries()).map(([k, v]) => [k, toStorageValue(v)])
                    : []
            };
        }
        if (Object.hasOwn(val, '_projected')) {
            return {
                kind: 'projected',
                projected: toStorageRow(val._projected),
                sourceRow: val._sourceRow !== undefined ? serializeSpillValue(val._sourceRow) : null
            };
        }
        if (val.isGroup) {
            const extra = {};
            for (const [k, v] of Object.entries(val)) {
                if (k !== 'isGroup' && k !== 'rows' && k !== 'key' && k !== '_aggResults') {
                    extra[k] = serializeSpillValue(v);
                }
            }
            return {
                kind: 'group',
                key: val.key ?? null,
                rows: Array.isArray(val.rows) ? val.rows.map(r => serializeSpillValue(r)) : [],
                aggResults: val._aggResults instanceof Map
                    ? Array.from(val._aggResults.entries()).map(([k, v]) => [k, toStorageValue(v)])
                    : null,
                extra
            };
        }
        const entries = {};
        for (const [k, subVal] of Object.entries(val)) {
            entries[k] = serializeSpillValue(subVal);
        }
        return { kind: 'object', entries };
    }
    return { kind: 'scalar', raw: toStorageValue(val) };
}

/**
 * Restores a runtime row or value previously encoded by `serializeSpillValue()`.
 *
 * @param {Object} payload - Decoded NDJSON spill payload
 * @returns {*} Restored runtime value, row, or container
 */
export function deserializeSpillValue(payload) {
    if (!payload || typeof payload !== 'object') {
        return payload;
    }
    switch (payload.kind) {
        case 'array': {
            const arr = fromStorageRow(payload.values);
            if (payload.meta) {
                arr._meta = { key: payload.meta.key, txId: payload.meta.txId };
            }
            return arr;
        }
        case 'window': {
            return {
                _windowRow: true,
                baseRow: deserializeSpillValue(payload.baseRow),
                _windowResults: new Map(
                    (payload.windowResults || []).map(([k, v]) => [k, fromStorageValue(v)])
                )
            };
        }
        case 'projected': {
            const out = { _projected: fromStorageRow(payload.projected) };
            if (payload.sourceRow !== null && payload.sourceRow !== undefined) {
                out._sourceRow = deserializeSpillValue(payload.sourceRow);
            }
            return out;
        }
        case 'group': {
            const group = {};
            if (payload.extra) {
                for (const [k, v] of Object.entries(payload.extra)) {
                    group[k] = deserializeSpillValue(v);
                }
            }
            group.isGroup = true;
            group.rows = Array.isArray(payload.rows)
                ? payload.rows.map(r => deserializeSpillValue(r))
                : [];
            if (payload.key !== null && payload.key !== undefined) {
                group.key = payload.key;
            }
            if (Array.isArray(payload.aggResults)) {
                group._aggResults = new Map(
                    payload.aggResults.map(([k, v]) => [k, fromStorageValue(v)])
                );
            }
            return group;
        }
        case 'object': {
            const obj = {};
            for (const [k, entry] of Object.entries(payload.entries || {})) {
                obj[k] = deserializeSpillValue(entry);
            }
            return obj;
        }
        case 'scalar':
            return fromStorageValue(payload.raw);
        default:
            return payload;
    }
}

/**
 * Buffered lazy NDJSON writer for operator spill partitions and external sort runs.
 * Optionally enforces a `SpillBudget` (`temp_file_limit`, SQLSTATE `53400`).
 */
export class SpillFileWriter {
    /**
     * @param {string} filePath - Path to the temporary NDJSON spill file
     * @param {Object} [options={}]
     * @param {SpillBudget|null} [options.budget=null] - Shared temporary-file byte budget
     * @param {number} [options.limitBytes=-1] - Standalone byte limit when no shared `budget` is passed
     */
    constructor(filePath, options = {}) {
        this.filePath = filePath;
        this.handle = null;
        this.buffer = '';
        this.hasData = false;
        this.bytesWritten = 0;
        this.budget = options?.budget instanceof SpillBudget
            ? options.budget
            : (typeof options?.limitBytes === 'number' && options.limitBytes >= 0
                ? new SpillBudget(options.limitBytes)
                : null);
    }

    /**
     * Appends a JSON-serializable record, enforcing `temp_file_limit` and flushing to disk
     * once buffered chunks exceed 16 KB.
     * @param {*} record
     */
    async writeRecord(record) {
        const line = `${JSON.stringify(record)}\n`;
        const lineBytes = Buffer.byteLength(line, 'utf8');
        if (this.budget) {
            this.budget.consume(lineBytes);
        }
        this.bytesWritten += lineBytes;
        this.hasData = true;
        this.buffer += line;
        if (this.buffer.length >= SPILL_WRITE_FLUSH_BYTES) {
            await this.flush();
        }
    }

    /**
     * Flushes any buffered NDJSON text to the underlying file handle, opening it lazily on first write.
     */
    async flush() {
        if (this.buffer.length === 0) return;
        if (!this.handle) {
            this.handle = await fs.promises.open(this.filePath, 'w');
        }
        const chunk = this.buffer;
        this.buffer = '';
        await this.handle.write(chunk, null, 'utf8');
    }

    /**
     * Flushes remaining buffered bytes and closes the file descriptor.
     */
    async close() {
        try {
            await this.flush();
        } finally {
            if (this.handle) {
                const h = this.handle;
                this.handle = null;
                await h.close();
            }
        }
    }
}

/**
 * Streams parsed NDJSON records from a spill file, closing streams deterministically
 * even on early iteration termination (e.g., LIMIT or query cancellation).
 *
 * @param {string} filePath - Absolute path to the NDJSON spill file
 * @yields {*} Parsed record
 */
export async function* readSpillRecords(filePath) {
    const stream = fs.createReadStream(filePath, { encoding: 'utf8' });
    const rl = readline.createInterface({ input: stream, crlfDelay: Infinity });
    try {
        for await (const line of rl) {
            if (line.length > 0) {
                yield JSON.parse(line);
            }
        }
    } finally {
        rl.close();
        stream.destroy();
    }
}

/**
 * Safely closes an array of SpillFileWriters without masking earlier errors.
 *
 * @param {Array<SpillFileWriter>|null|undefined} writers
 */
export async function closeAllWriters(writers) {
    if (!writers) return;
    await Promise.allSettled(writers.map(w => w.close()));
}

/**
 * Creates a temporary operator spill directory under `baseDir` (default `os.tmpdir()`)
 * and stamps an owner PID marker so startup sweeps can reclaim orphaned crash directories
 * without deleting active spill directories of live concurrent processes.
 *
 * @param {'hashjoin'|'hashsemijoin'|'hashantijoin'|'sort'|'agg'|'distinct'|'mergejoin'|'copy'} kind - Operator spill category
 * @param {string} [baseDir=os.tmpdir()] - Parent temporary directory
 * @returns {Promise<string>} Created temporary spill directory path
 */
export async function createSpillDir(kind, baseDir = os.tmpdir()) {
    const dir = await fs.promises.mkdtemp(path.join(baseDir, `relational-${kind}-`));
    const ownerPayload = JSON.stringify({
        pid: process.pid,
        createdAt: Date.now()
    });
    await fs.promises.writeFile(path.join(dir, SPILL_OWNER_FILENAME), ownerPayload, 'utf8').catch(() => {});
    return dir;
}

/**
 * Sweeps orphaned `relational-{hashjoin,sort,agg,mergejoin,copy}-*` spill directories
 * left behind by crashed processes. Never deletes directories owned by live processes
 * or legacy directories younger than `maxAgeMs`.
 *
 * @param {Object} [options={}]
 * @param {string} [options.baseDir=os.tmpdir()] - Directory to scan for spill subdirectories
 * @param {number} [options.maxAgeMs=DEFAULT_SPILL_MAX_AGE_MS] - Age threshold for unmarked spill directories
 * @param {number} [options.nowMs=Date.now()] - Current epoch timestamp override (for deterministic testing)
 * @param {(pid: number) => boolean} [options.isPidAlive=isProcessAlive] - Process liveness probe
 * @returns {Promise<string[]>} Absolute paths of removed stale spill directories
 */
export async function sweepStaleSpillDirs({
    baseDir = os.tmpdir(),
    maxAgeMs = DEFAULT_SPILL_MAX_AGE_MS,
    nowMs = Date.now(),
    isPidAlive = isProcessAlive
} = {}) {
    let entries;
    try {
        entries = await fs.promises.readdir(baseDir, { withFileTypes: true });
    } catch {
        return [];
    }

    const removed = [];
    for (const entry of entries) {
        if (!entry.isDirectory()) {
            continue;
        }
        if (!SPILL_DIR_PREFIXES.some(prefix => entry.name.startsWith(prefix))) {
            continue;
        }

        const fullPath = path.join(baseDir, entry.name);
        try {
            let shouldRemove = false;
            let hasOwnerPid = false;
            try {
                // eslint-disable-next-line no-await-in-loop
                const rawOwner = await fs.promises.readFile(path.join(fullPath, SPILL_OWNER_FILENAME), 'utf8');
                const owner = JSON.parse(rawOwner);
                if (Number.isSafeInteger(owner?.pid) && owner.pid > 0) {
                    hasOwnerPid = true;
                    // Never sweep directories owned by this process or any live sibling process
                    if (owner.pid !== process.pid && !isPidAlive(owner.pid)) {
                        shouldRemove = true;
                    }
                }
            } catch {
                // Missing or unreadable owner file falls back to mtime age threshold
            }

            if (!hasOwnerPid) {
                // eslint-disable-next-line no-await-in-loop
                const stat = await fs.promises.stat(fullPath);
                if ((nowMs - stat.mtimeMs) >= maxAgeMs) {
                    shouldRemove = true;
                }
            }

            if (shouldRemove) {
                // eslint-disable-next-line no-await-in-loop
                await fs.promises.rm(fullPath, { recursive: true, force: true });
                removed.push(fullPath);
            }
        } catch {
            // Ignore concurrent removals or permission errors on unrelated temp dirs
        }
    }
    return removed;
}
