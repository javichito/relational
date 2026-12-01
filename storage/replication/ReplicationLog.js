import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { encode as binaryEncode, decode as binaryDecode } from '../lsm/BinaryCodec.js';
import { CorruptionError } from '../lsm/FormatVersion.js';
import { fsyncDirectory, writeAll } from '../lsm/VersionSet.js';
import Mutex from '../../utils/Mutex.js';
import { ZERO_LSN } from './lsn.js';

export const REPLICATION_DIRNAME = 'replication';
export const REPLICATION_LOG_FILENAME = 'repl.log';
export const REPLICATION_STATE_FILENAME = 'REPL_STATE.json';

export const REPL_FRAME_KIND = Object.freeze({
    WAL_BATCH: 1,
    CATALOG_EDIT: 2,
    CLUSTER_EDIT: 3,
    COMMIT_TS: 4
});

// TotalLen (4) + LSN (8) + Timeline (4) + Kind (1) + TimestampMs (8) + CRC32 (4)
const FRAME_OVERHEAD_BYTES = 4 + 8 + 4 + 1 + 8 + 4;
const HEADER_BEFORE_PAYLOAD = 4 + 8 + 4 + 1 + 8;
const MAX_REPL_FRAME_BYTES = 64 * 1024 * 1024;

const crcTable = new Int32Array(256);
for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) {
        c = (c & 1) ? (0xEDB88320 ^ (c >>> 1)) : (c >>> 1);
    }
    crcTable[i] = c;
}

/**
 * Computes IEEE 802.3 CRC32 over a Buffer slice.
 * @param {Buffer} buffer - Byte buffer to checksum
 * @returns {number}
 */
function crc32(buffer) {
    let crc = -1;
    for (let i = 0; i < buffer.length; i++) {
        crc = (crc >>> 8) ^ crcTable[(crc ^ buffer[i]) & 0xFF];
    }
    return (crc ^ -1) >>> 0;
}

/**
 * Encodes a length-prefixed UTF-8 string using a 2-byte unsigned big-endian prefix.
 * @param {string} str - String value
 * @returns {Buffer}
 */
function encodeShortString(str) {
    const strBuf = Buffer.from(str, 'utf8');
    const out = Buffer.allocUnsafe(2 + strBuf.length);
    out.writeUInt16BE(strBuf.length, 0);
    strBuf.copy(out, 2);
    return out;
}

/**
 * Decodes a 2-byte length-prefixed UTF-8 string from `buf` starting at `offset`.
 * @param {Buffer} buf - Source buffer
 * @param {number} offset - Starting byte offset
 * @returns {{ value: string, nextOffset: number }}
 */
function decodeShortString(buf, offset) {
    if (offset + 2 > buf.length) {
        throw new Error('ReplicationLog: truncated string length prefix');
    }
    const len = buf.readUInt16BE(offset);
    if (offset + 2 + len > buf.length) {
        throw new Error('ReplicationLog: truncated string payload');
    }
    return {
        value: buf.subarray(offset + 2, offset + 2 + len).toString('utf8'),
        nextOffset: offset + 2 + len
    };
}

/**
 * Serializes a replication payload into binary form according to `kind`.
 * @param {number} kind - Entry from `REPL_FRAME_KIND`
 * @param {Object} payload - Structured payload for the frame kind
 * @returns {Buffer}
 */
function encodePayload(kind, payload) {
    switch (kind) {
        case REPL_FRAME_KIND.WAL_BATCH: {
            const parts = [encodeShortString(payload.dbName)];
            const tsBuf = Buffer.allocUnsafe(10);
            tsBuf.writeBigUInt64BE(BigInt(payload.maxCommitTs ?? 0), 0);
            const entriesByLsm = payload.entriesByLsm instanceof Map
                ? [...payload.entriesByLsm.entries()]
                : (Array.isArray(payload.entriesByLsm) ? payload.entriesByLsm : Object.entries(payload.entriesByLsm || {}));
            tsBuf.writeUInt16BE(entriesByLsm.length, 8);
            parts.push(tsBuf);

            for (const [lsmName, entries] of entriesByLsm) {
                parts.push(encodeShortString(lsmName));
                const cntBuf = Buffer.allocUnsafe(4);
                cntBuf.writeUInt32BE(entries.length, 0);
                parts.push(cntBuf);

                for (const entry of entries) {
                    const keyBuf = Buffer.from(entry.key, 'utf8');
                    const valBuf = entry.type === 'put' ? binaryEncode(entry.value) : Buffer.alloc(0);
                    const entryBuf = Buffer.allocUnsafe(1 + 4 + 4 + keyBuf.length + valBuf.length);
                    entryBuf.writeUInt8(entry.type === 'put' ? 0 : 1, 0);
                    entryBuf.writeUInt32BE(keyBuf.length, 1);
                    entryBuf.writeUInt32BE(valBuf.length, 5);
                    keyBuf.copy(entryBuf, 9);
                    if (valBuf.length > 0) {
                        valBuf.copy(entryBuf, 9 + keyBuf.length);
                    }
                    parts.push(entryBuf);
                }
            }
            return Buffer.concat(parts);
        }
        case REPL_FRAME_KIND.CATALOG_EDIT: {
            return Buffer.concat([
                encodeShortString(payload.dbName),
                Buffer.from(JSON.stringify(payload.edit), 'utf8')
            ]);
        }
        case REPL_FRAME_KIND.CLUSTER_EDIT: {
            return Buffer.from(JSON.stringify(payload.edit), 'utf8');
        }
        case REPL_FRAME_KIND.COMMIT_TS: {
            const dbPart = encodeShortString(payload.dbName);
            const tsBuf = Buffer.allocUnsafe(8);
            tsBuf.writeBigUInt64BE(BigInt(payload.commitTs ?? 0), 0);
            return Buffer.concat([dbPart, tsBuf]);
        }
        default:
            throw new Error(`ReplicationLog: unsupported frame kind ${kind}`);
    }
}

/**
 * Deserializes a binary replication payload according to `kind`.
 * @param {number} kind - Entry from `REPL_FRAME_KIND`
 * @param {Buffer} buf - Raw payload buffer
 * @returns {Object}
 */
function decodePayload(kind, buf) {
    switch (kind) {
        case REPL_FRAME_KIND.WAL_BATCH: {
            const { value: dbName, nextOffset } = decodeShortString(buf, 0);
            let offset = nextOffset;
            if (offset + 10 > buf.length) {
                throw new Error('ReplicationLog: truncated WAL_BATCH header');
            }
            const maxCommitTs = Number(buf.readBigUInt64BE(offset));
            const lsmCount = buf.readUInt16BE(offset + 8);
            offset += 10;

            const entriesByLsm = [];
            for (let i = 0; i < lsmCount; i++) {
                const lsmNameRes = decodeShortString(buf, offset);
                offset = lsmNameRes.nextOffset;
                if (offset + 4 > buf.length) {
                    throw new Error('ReplicationLog: truncated LSM entry count');
                }
                const entryCount = buf.readUInt32BE(offset);
                offset += 4;
                const entries = new Array(entryCount);
                for (let j = 0; j < entryCount; j++) {
                    if (offset + 9 > buf.length) {
                        throw new Error('ReplicationLog: truncated WAL entry header');
                    }
                    const typeByte = buf.readUInt8(offset);
                    const keyLen = buf.readUInt32BE(offset + 1);
                    const valLen = buf.readUInt32BE(offset + 5);
                    offset += 9;
                    if (offset + keyLen + valLen > buf.length) {
                        throw new Error('ReplicationLog: truncated WAL entry body');
                    }
                    const key = buf.subarray(offset, offset + keyLen).toString('utf8');
                    offset += keyLen;
                    let value;
                    if (typeByte === 0) {
                        value = binaryDecode(buf.subarray(offset, offset + valLen));
                    }
                    offset += valLen;
                    entries[j] = typeByte === 0 ? { type: 'put', key, value } : { type: 'del', key };
                }
                entriesByLsm.push([lsmNameRes.value, entries]);
            }
            return { dbName, maxCommitTs, entriesByLsm };
        }
        case REPL_FRAME_KIND.CATALOG_EDIT: {
            const { value: dbName, nextOffset } = decodeShortString(buf, 0);
            const edit = JSON.parse(buf.subarray(nextOffset).toString('utf8'));
            return { dbName, edit };
        }
        case REPL_FRAME_KIND.CLUSTER_EDIT: {
            const edit = JSON.parse(buf.toString('utf8'));
            return { edit };
        }
        case REPL_FRAME_KIND.COMMIT_TS: {
            const { value: dbName, nextOffset } = decodeShortString(buf, 0);
            if (nextOffset + 8 > buf.length) {
                throw new Error('ReplicationLog: truncated COMMIT_TS payload');
            }
            const commitTs = Number(buf.readBigUInt64BE(nextOffset));
            return { dbName, commitTs };
        }
        default:
            throw new Error(`ReplicationLog: unsupported frame kind ${kind}`);
    }
}

/**
 * Serializes a complete CRC32-protected replication frame buffer.
 * @param {Object} params
 * @param {bigint} params.lsn - Monotonic 64-bit LSN
 * @param {number} params.timeline - 32-bit timeline ID
 * @param {number} params.kind - Frame kind (`REPL_FRAME_KIND`)
 * @param {number} params.timestampMs - Wall-clock timestamp in ms
 * @param {Object} params.payload - Frame payload
 * @returns {Buffer}
 */
export function encodeReplicationFrame({ lsn, timeline, kind, timestampMs, payload }) {
    const payloadBuf = encodePayload(kind, payload);
    const totalLen = (FRAME_OVERHEAD_BYTES - 4) + payloadBuf.length;
    if (totalLen + 4 > MAX_REPL_FRAME_BYTES) {
        throw new Error(`Replication frame size ${totalLen + 4} exceeds max ${MAX_REPL_FRAME_BYTES}`);
    }
    const frameBuf = Buffer.allocUnsafe(4 + totalLen);
    frameBuf.writeUInt32BE(totalLen, 0);
    frameBuf.writeBigUInt64BE(BigInt(lsn), 4);
    frameBuf.writeUInt32BE(timeline >>> 0, 12);
    frameBuf.writeUInt8(kind, 16);
    frameBuf.writeBigUInt64BE(BigInt(Math.max(0, Math.trunc(timestampMs))), 17);
    payloadBuf.copy(frameBuf, HEADER_BEFORE_PAYLOAD);
    const checksum = crc32(frameBuf.subarray(0, 4 + totalLen - 4));
    frameBuf.writeUInt32BE(checksum, 4 + totalLen - 4);
    return frameBuf;
}

/**
 * Decodes and CRC-verifies a single binary replication frame buffer.
 * @param {Buffer} rawFrame - Complete frame buffer beginning with `TotalLen`
 * @returns {{ lsn: bigint, timeline: number, kind: number, timestampMs: number, payload: Object, rawFrame: Buffer }}
 */
export function decodeReplicationFrame(rawFrame) {
    if (!Buffer.isBuffer(rawFrame) || rawFrame.length < FRAME_OVERHEAD_BYTES) {
        throw new Error('ReplicationLog: truncated frame buffer');
    }
    const totalLen = rawFrame.readUInt32BE(0);
    if (totalLen + 4 !== rawFrame.length || totalLen + 4 > MAX_REPL_FRAME_BYTES) {
        throw new Error(`ReplicationLog: frame length mismatch (declared ${totalLen + 4}, got ${rawFrame.length})`);
    }
    const expectedCrc = rawFrame.readUInt32BE(rawFrame.length - 4);
    const actualCrc = crc32(rawFrame.subarray(0, rawFrame.length - 4));
    if (expectedCrc !== actualCrc) {
        throw new Error('ReplicationLog: CRC32 checksum mismatch on replication frame');
    }

    const lsn = rawFrame.readBigUInt64BE(4);
    const timeline = rawFrame.readUInt32BE(12);
    const kind = rawFrame.readUInt8(16);
    const timestampMs = Number(rawFrame.readBigUInt64BE(17));
    const payloadBuf = rawFrame.subarray(HEADER_BEFORE_PAYLOAD, rawFrame.length - 4);
    const payload = decodePayload(kind, payloadBuf);

    return {
        lsn,
        timeline,
        kind,
        timestampMs,
        payload,
        rawFrame
    };
}

/**
 * Cluster-wide, CRC32-protected binary replication stream log and persistent state store.
 * Assigns monotonic 64-bit LSNs across UnifiedWal, Catalog, and Cluster manifest writes
 * and uses microtask-coalesced group fsync so primary throughput stays high.
 */
export class ReplicationLog {
    /**
     * @param {string} rootDataDir - Cluster root data directory
     * @param {Object} [options={}]
     * @param {number} [options.groupCommitDelayMs=0] - Coalescing wait window in ms
     * @param {number} [options.groupCommitMaxBatchSize=64] - Max frames per fsync batch
     */
    constructor(rootDataDir, options = {}) {
        this.rootDataDir = rootDataDir;
        this.replDir = path.join(rootDataDir, REPLICATION_DIRNAME);
        this.logPath = path.join(this.replDir, REPLICATION_LOG_FILENAME);
        this.statePath = path.join(this.replDir, REPLICATION_STATE_FILENAME);

        this.groupCommitDelayMs = options.groupCommitDelayMs ?? 0;
        this.groupCommitMaxBatchSize = options.groupCommitMaxBatchSize ?? 64;
        this.groupCommitMaxBatchBytes = options.groupCommitMaxBatchBytes ?? (4 * 1024 * 1024);

        this.fd = null;
        this.bytesWritten = 0;
        this.closed = true;

        this.systemId = null;
        this.timeline = 1;
        this.currentLsn = ZERO_LSN;
        this.flushedLsn = ZERO_LSN;
        this.earliestLsn = ZERO_LSN;
        this.replayedLsn = ZERO_LSN;
        this.role = 'primary';
        this.primaryConnInfo = null;

        /** @type {Map<bigint, { offset: number, length: number }>} */
        this._lsnOffsets = new Map();
        /** @type {Set<(frame: Object) => void>} */
        this._listeners = new Set();

        this._ioMutex = new Mutex();
        this._pendingQueue = [];
        this._pendingBytes = 0;
        this._flushPromise = null;
        this._delayTimer = null;
        this._wakeDelay = null;
        this._forceFlushImmediate = false;
    }

    /**
     * Opens the replication directory, loads persisted state, and scans existing
     * `repl.log` frames to rebuild the LSN index and clean up any torn tail record.
     */
    async open() {
        await fs.mkdir(this.replDir, { recursive: true });
        await fs.unlink(`${this.statePath}.tmp`).catch(() => {});

        await this._loadStateFile();
        let logExisted = false;
        try {
            await fs.stat(this.logPath);
            logExisted = true;
        } catch (err) {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        }
        this.fd = await fs.open(this.logPath, 'a+');
        if (!logExisted) {
            await fsyncDirectory(this.replDir);
        }
        try {
            const st = await this.fd.stat();
            this.bytesWritten = st.size;
            this.closed = false;

            await this._scanExistingLog();

            if (this.currentLsn < this.flushedLsn) {
                this.currentLsn = this.flushedLsn;
            }
            if (this.replayedLsn > this.currentLsn) {
                this.currentLsn = this.replayedLsn;
            }

            await this.saveState();
        } catch (err) {
            await this.fd.close().catch(() => {});
            this.fd = null;
            this.closed = true;
            throw err;
        }
    }

    /**
     * Loads `REPL_STATE.json` if present, or initializes defaults for a fresh cluster.
     * @private
     */
    async _loadStateFile() {
        try {
            const raw = await fs.readFile(this.statePath, 'utf8');
            const parsed = JSON.parse(raw);
            if (typeof parsed.systemId === 'string' && /^\d+$/.test(parsed.systemId)) {
                this.systemId = parsed.systemId;
            }
            if (Number.isSafeInteger(parsed.timeline) && parsed.timeline >= 1) {
                this.timeline = parsed.timeline;
            }
            if (parsed.currentLsn !== undefined) {
                this.currentLsn = BigInt(parsed.currentLsn);
            }
            if (parsed.flushedLsn !== undefined) {
                this.flushedLsn = BigInt(parsed.flushedLsn);
            }
            if (parsed.earliestLsn !== undefined) {
                this.earliestLsn = BigInt(parsed.earliestLsn);
            }
            if (parsed.replayedLsn !== undefined) {
                this.replayedLsn = BigInt(parsed.replayedLsn);
            }
            if (parsed.role === 'primary' || parsed.role === 'standby') {
                this.role = parsed.role;
            }
            if (parsed.primaryConnInfo !== undefined) {
                this.primaryConnInfo = parsed.primaryConnInfo;
            }
        } catch (err) {
            if (err.code !== 'ENOENT') {
                console.error('ReplicationLog: ignoring unreadable REPL_STATE.json:', err.message);
            }
        }

        if (!this.systemId) {
            // Positive 63-bit integer formatted as decimal string like PostgreSQL system identifiers
            const rnd = crypto.randomBytes(8);
            const hi = rnd.readUInt32BE(0) & 0x7FFFFFFF;
            const lo = rnd.readUInt32BE(4);
            this.systemId = ((BigInt(hi) << 32n) | BigInt(lo)).toString(10);
        }
    }

    async _hasValidFrameAfter(startOffset) {
        const remaining = this.bytesWritten - startOffset;
        if (remaining < FRAME_OVERHEAD_BYTES) {
            return false;
        }
        if (remaining > MAX_REPL_FRAME_BYTES) {
            return true;
        }
        const scanLen = Math.min(remaining, 8 * 1024 * 1024);
        const scanBuf = Buffer.allocUnsafe(scanLen);
        let totalRead = 0;
        while (totalRead < scanLen) {
            // eslint-disable-next-line no-await-in-loop
            const { bytesRead } = await this.fd.read(scanBuf, totalRead, scanLen - totalRead, startOffset + totalRead);
            if (bytesRead === 0) break;
            totalRead += bytesRead;
        }
        const slice = scanBuf.subarray(0, totalRead);
        for (let p = 0; p + FRAME_OVERHEAD_BYTES <= slice.length; p++) {
            const totalLen = slice.readUInt32BE(p);
            const frameLen = 4 + totalLen;
            if (frameLen < FRAME_OVERHEAD_BYTES || frameLen > MAX_REPL_FRAME_BYTES || p + frameLen > slice.length) {
                continue;
            }
            const lsn = slice.readBigUInt64BE(p + 4);
            const timeline = slice.readUInt32BE(p + 12);
            const kind = slice.readUInt8(p + 16);
            if (
                lsn <= ZERO_LSN ||
                timeline < 1 ||
                kind < REPL_FRAME_KIND.WAL_BATCH ||
                kind > REPL_FRAME_KIND.COMMIT_TS
            ) {
                continue;
            }
            const expectedCrc = slice.readUInt32BE(p + frameLen - 4);
            const actualCrc = crc32(slice.subarray(p, p + frameLen - 4));
            if (expectedCrc === actualCrc) {
                return true;
            }
        }
        return false;
    }

    /**
     * Scans `repl.log` sequentially from offset 0, indexing valid frames, truncating
     * torn EOF tails with fsync, and throwing `CorruptionError` on mid-log corruption.
     * @private
     */
    async _scanExistingLog() {
        this._lsnOffsets.clear();
        if (this.bytesWritten === 0) {
            return;
        }

        let offset = 0;
        let maxLsnFound = ZERO_LSN;
        let minLsnFound = null;

        while (offset + 4 <= this.bytesWritten) {
            const lenBuf = Buffer.allocUnsafe(4);
            // eslint-disable-next-line no-await-in-loop
            const { bytesRead: lenRead } = await this.fd.read(lenBuf, 0, 4, offset);
            if (lenRead < 4) break;

            const totalLen = lenBuf.readUInt32BE(0);
            const frameLen = 4 + totalLen;
            if (frameLen < FRAME_OVERHEAD_BYTES || frameLen > MAX_REPL_FRAME_BYTES || offset + frameLen > this.bytesWritten) {
                // eslint-disable-next-line no-await-in-loop
                if (this.bytesWritten - offset > MAX_REPL_FRAME_BYTES || await this._hasValidFrameAfter(offset + 1)) {
                    throw new CorruptionError(
                        this.logPath,
                        offset,
                        null,
                        null,
                        'replication log',
                        `Invalid frame length ${frameLen} in mid-log`
                    );
                }
                // Truncate incomplete tail written before an unclean crash
                // eslint-disable-next-line no-await-in-loop
                await this.fd.truncate(offset);
                // eslint-disable-next-line no-await-in-loop
                await this.fd.sync();
                this.bytesWritten = offset;
                break;
            }

            const frameBuf = Buffer.allocUnsafe(frameLen);
            // eslint-disable-next-line no-await-in-loop
            const { bytesRead } = await this.fd.read(frameBuf, 0, frameLen, offset);
            if (bytesRead < frameLen) {
                // eslint-disable-next-line no-await-in-loop
                await this.fd.truncate(offset);
                // eslint-disable-next-line no-await-in-loop
                await this.fd.sync();
                this.bytesWritten = offset;
                break;
            }

            const expectedCrc = frameBuf.readUInt32BE(frameLen - 4);
            const actualCrc = crc32(frameBuf.subarray(0, frameLen - 4));
            if (expectedCrc !== actualCrc) {
                if (offset + frameLen < this.bytesWritten) {
                    throw new CorruptionError(
                        this.logPath,
                        offset,
                        expectedCrc,
                        actualCrc,
                        'replication log',
                        'Replication frame CRC32 mismatch'
                    );
                }
                // eslint-disable-next-line no-await-in-loop
                await this.fd.truncate(offset);
                // eslint-disable-next-line no-await-in-loop
                await this.fd.sync();
                this.bytesWritten = offset;
                break;
            }

            const lsn = frameBuf.readBigUInt64BE(4);
            this._lsnOffsets.set(lsn, { offset, length: frameLen });
            if (minLsnFound === null) {
                minLsnFound = lsn;
            }
            if (lsn > maxLsnFound) {
                maxLsnFound = lsn;
            }
            offset += frameLen;
        }

        if (offset < this.bytesWritten) {
            await this.fd.truncate(offset);
            await this.fd.sync();
            this.bytesWritten = offset;
        }

        if (minLsnFound !== null && (this.earliestLsn === ZERO_LSN || minLsnFound < this.earliestLsn)) {
            this.earliestLsn = minLsnFound;
        }
        if (maxLsnFound > this.flushedLsn) {
            this.flushedLsn = maxLsnFound;
        }
        if (maxLsnFound > this.currentLsn) {
            this.currentLsn = maxLsnFound;
        }
    }

    /**
     * Atomically persists replication metadata state (`REPL_STATE.json`).
     */
    async saveState() {
        const tmpPath = `${this.statePath}.tmp`;
        const body = JSON.stringify({
            systemId: this.systemId,
            timeline: this.timeline,
            currentLsn: this.currentLsn.toString(),
            flushedLsn: this.flushedLsn.toString(),
            earliestLsn: this.earliestLsn.toString(),
            replayedLsn: this.replayedLsn.toString(),
            role: this.role,
            primaryConnInfo: this.primaryConnInfo
        }, null, 2) + '\n';

        let handle = null;
        try {
            handle = await fs.open(tmpPath, 'w');
            await handle.writeFile(body, 'utf8');
            await handle.sync();
        } finally {
            if (handle) {
                await handle.close();
            }
        }
        await fs.rename(tmpPath, this.statePath);
        await fsyncDirectory(this.replDir);
    }

    /**
     * Resets the local replication log watermark state (e.g. after restoring from `BASE_BACKUP`).
     * @param {Object} state
     * @param {string} [state.systemId]
     * @param {number} [state.timeline]
     * @param {bigint} [state.baseLsn]
     * @param {'primary'|'standby'} [state.role]
     */
    async resetToBaseLsn({ systemId, timeline, baseLsn, role }) {
        await this.flushPending();
        await this._ioMutex.runExclusive(async () => {
            if (this.fd) {
                await this.fd.truncate(0);
                await this.fd.sync();
            }
            this.bytesWritten = 0;
            this._lsnOffsets.clear();
            if (systemId) this.systemId = String(systemId);
            if (Number.isSafeInteger(timeline) && timeline >= 1) this.timeline = timeline;
            if (role === 'primary' || role === 'standby') this.role = role;
            const target = BigInt(baseLsn ?? 0n);
            this.currentLsn = target;
            this.flushedLsn = target;
            this.earliestLsn = target;
            this.replayedLsn = target;
            await this.saveState();
        });
    }

    /**
     * Registers a listener invoked after each frame is durably flushed to `repl.log`.
     * @param {(frame: Object) => void} listener
     * @returns {() => void} Unsubscribe callback
     */
    subscribe(listener) {
        this._listeners.add(listener);
        return () => {
            this._listeners.delete(listener);
        };
    }

    /**
     * Appends a new frame on the primary, synchronously assigning a monotonic LSN
     * and queuing durable group-fsync persistence.
     * @param {number} kind - Entry from `REPL_FRAME_KIND`
     * @param {Object} payload - Frame payload object
     * @param {Object} [options={}]
     * @param {number} [options.timestampMs=Date.now()]
     * @returns {{ lsn: bigint, timeline: number, kind: number, timestampMs: number, rawFrame: Buffer, flushPromise: Promise<void> }}
     */
    appendFrame(kind, payload, options = {}) {
        if (this.closed || !this.fd) {
            throw new Error('Cannot append to closed ReplicationLog');
        }
        const timestampMs = options.timestampMs ?? Date.now();
        const lsn = options.explicitLsn !== undefined ? BigInt(options.explicitLsn) : (this.currentLsn + 1n);
        if (lsn > this.currentLsn) {
            this.currentLsn = lsn;
        }
        const timeline = options.explicitTimeline ?? this.timeline;
        const rawFrame = encodeReplicationFrame({ lsn, timeline, kind, timestampMs, payload });

        const flushPromise = this._enqueueWrite({
            lsn,
            timeline,
            kind,
            timestampMs,
            payload,
            rawFrame
        });

        return { lsn, timeline, kind, timestampMs, rawFrame, flushPromise };
    }

    /**
     * Persists a pre-framed replication record received from the primary on a standby.
     * Validates CRC32 before writing so network corruption cannot enter local storage.
     * @param {Buffer} rawFrame - Raw framed bytes sent by the primary
     * @returns {Promise<Object>} Decoded frame descriptor once durably flushed
     */
    async appendRawFrame(rawFrame) {
        if (this.closed || !this.fd) {
            throw new Error('Cannot append raw frame to closed ReplicationLog');
        }
        const decoded = decodeReplicationFrame(rawFrame);
        if (decoded.lsn <= this.flushedLsn) {
            return decoded;
        }
        if (decoded.lsn > this.currentLsn) {
            this.currentLsn = decoded.lsn;
        }
        if (decoded.timeline > this.timeline) {
            this.timeline = decoded.timeline;
        }
        await this._enqueueWrite(decoded);
        return decoded;
    }

    _enqueueWrite(frameMeta) {
        return new Promise((resolve, reject) => {
            this._pendingQueue.push({ frameMeta, buf: frameMeta.rawFrame, resolve, reject });
            this._pendingBytes += frameMeta.rawFrame.length;

            if (
                this._wakeDelay &&
                (this._pendingQueue.length >= this.groupCommitMaxBatchSize ||
                    this._pendingBytes >= this.groupCommitMaxBatchBytes)
            ) {
                this._wakeDelay();
            }

            if (!this._flushPromise) {
                this._flushPromise = this._runFlushLoop();
            }
        });
    }

    async _runFlushLoop() {
        try {
            // Yield one microtask to coalesce concurrent transaction commits cleanly
            await Promise.resolve();
            await this._ioMutex.runExclusive(async () => {
                while (this._pendingQueue.length > 0) {
                    if (
                        this.groupCommitDelayMs > 0 &&
                        !this._forceFlushImmediate &&
                        this._pendingQueue.length < this.groupCommitMaxBatchSize &&
                        this._pendingBytes < this.groupCommitMaxBatchBytes
                    ) {
                        // eslint-disable-next-line no-await-in-loop
                        await new Promise((resolve) => {
                            let done = false;
                            const finish = () => {
                                if (done) return;
                                done = true;
                                if (this._delayTimer) {
                                    clearTimeout(this._delayTimer);
                                    this._delayTimer = null;
                                }
                                this._wakeDelay = null;
                                resolve();
                            };
                            this._wakeDelay = finish;
                            this._delayTimer = setTimeout(finish, this.groupCommitDelayMs);
                            this._delayTimer.unref?.();
                        });
                    }

                    if (this._pendingQueue.length === 0) {
                        break;
                    }

                    const batch = [];
                    let batchBytes = 0;
                    while (
                        this._pendingQueue.length > 0 &&
                        batch.length < this.groupCommitMaxBatchSize &&
                        (batch.length === 0 || (batchBytes + this._pendingQueue[0].buf.length) <= this.groupCommitMaxBatchBytes)
                    ) {
                        const item = this._pendingQueue.shift();
                        this._pendingBytes -= item.buf.length;
                        batchBytes += item.buf.length;
                        batch.push(item);
                    }

                    try {
                        if (!this.fd) {
                            throw new Error(`Cannot write to closed replication log: ${this.logPath}`);
                        }
                        const combined = batch.length === 1
                            ? batch[0].buf
                            : Buffer.concat(batch.map((item) => item.buf), batchBytes);

                        const startOffset = this.bytesWritten;
                        // eslint-disable-next-line no-await-in-loop
                        await writeAll(this.fd, combined, this.logPath);
                        // eslint-disable-next-line no-await-in-loop
                        await this.fd.sync();

                        let cursor = startOffset;
                        for (const item of batch) {
                            const { lsn } = item.frameMeta;
                            this._lsnOffsets.set(lsn, { offset: cursor, length: item.buf.length });
                            cursor += item.buf.length;
                            if (this.earliestLsn === ZERO_LSN || lsn < this.earliestLsn) {
                                this.earliestLsn = lsn;
                            }
                            if (lsn > this.flushedLsn) {
                                this.flushedLsn = lsn;
                            }
                        }
                        this.bytesWritten += combined.length;

                        for (const item of batch) {
                            item.resolve();
                        }
                        for (const item of batch) {
                            for (const listener of this._listeners) {
                                try {
                                    listener(item.frameMeta);
                                } catch (listenerErr) {
                                    console.error('ReplicationLog listener error:', listenerErr);
                                }
                            }
                        }
                    } catch (err) {
                        for (const item of batch) {
                            item.reject(err);
                        }
                    }
                }
            });
        } finally {
            if (this._delayTimer) {
                clearTimeout(this._delayTimer);
                this._delayTimer = null;
            }
            this._wakeDelay = null;
            this._forceFlushImmediate = false;
            this._flushPromise = null;

            if (this._pendingQueue.length > 0) {
                this._flushPromise = this._runFlushLoop();
            }
        }
    }

    /**
     * Immediately flushes all queued replication frames to disk.
     * @returns {Promise<void>}
     */
    async flushPending() {
        this._forceFlushImmediate = true;
        if (this._wakeDelay) {
            this._wakeDelay();
        }
        while (this._flushPromise) {
            // eslint-disable-next-line no-await-in-loop
            await this._flushPromise;
        }
    }

    /**
     * Streams all durable frames with `lsn > startLsnExclusive` in strict LSN order.
     * @param {bigint} [startLsnExclusive=0n] - Last LSN already held by the caller
     * @returns {AsyncGenerator<Object>}
     */
    async *readFrom(startLsnExclusive = ZERO_LSN) {
        const after = BigInt(startLsnExclusive);
        const targetLsns = [...this._lsnOffsets.keys()]
            .filter((lsn) => lsn > after)
            .sort((a, b) => (a < b ? -1 : (a > b ? 1 : 0)));

        for (const lsn of targetLsns) {
            const loc = this._lsnOffsets.get(lsn);
            if (!loc || !this.fd) continue;
            const buf = Buffer.allocUnsafe(loc.length);
            // eslint-disable-next-line no-await-in-loop
            const { bytesRead } = await this.fd.read(buf, 0, loc.length, loc.offset);
            if (bytesRead !== loc.length) {
                throw new Error(`ReplicationLog: short read at offset ${loc.offset} for LSN ${lsn}`);
            }
            yield decodeReplicationFrame(buf);
        }
    }

    /**
     * Flushes pending writes, persists metadata state, and closes file descriptors cleanly.
     */
    async close() {
        if (this.closed) {
            return;
        }
        this.closed = true;
        await this.flushPending().catch(() => {});
        await this._ioMutex.runExclusive(async () => {
            await this.saveState().catch(() => {});
            if (this.fd) {
                await this.fd.close().catch(() => {});
                this.fd = null;
            }
        });
        this._listeners.clear();
    }
}
