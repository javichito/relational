import { crc32, CorruptionError } from '../storage/lsm/FormatVersion.js';
import { fsyncDirectory, writeAll } from '../storage/lsm/VersionSet.js';
import { defaultRealEnv } from './env/index.js';

const CRC_ENVELOPE_RE = /^crc32:([0-9a-fA-F]{8})\|([\s\S]*)$/;

/**
 * Serialize a manifest edit object into a CRC32-framed JSONL line buffer.
 * @param {Object} edit - Manifest edit record
 * @returns {Buffer}
 */
export function formatManifestLine(edit) {
    const json = JSON.stringify(edit);
    const checksum = crc32(Buffer.from(json, 'utf8')).toString(16).padStart(8, '0');
    return Buffer.from(`crc32:${checksum}|${json}\n`, 'utf8');
}

/**
 * Parse and verify a single manifest line, accepting both `crc32:<hex>|<json>`
 * records and legacy unframed JSON lines.
 * @param {string} rawLine - Single line without trailing newline
 * @returns {{ ok: true, edit: Object } | { ok: false, expected: number|null, actual: number|null, reason: string }}
 */
export function parseManifestLine(rawLine) {
    const trimmed = rawLine.trim();
    if (!trimmed) {
        return { ok: false, expected: null, actual: null, reason: 'Empty manifest line' };
    }

    let jsonPart = trimmed;
    let expectedCrc = null;
    let actualCrc = null;

    if (trimmed.startsWith('crc32:')) {
        const match = CRC_ENVELOPE_RE.exec(trimmed);
        if (!match) {
            return { ok: false, expected: null, actual: null, reason: 'Malformed CRC32 manifest envelope' };
        }
        expectedCrc = Number.parseInt(match[1], 16) >>> 0;
        jsonPart = match[2];
        actualCrc = crc32(Buffer.from(jsonPart, 'utf8'));
        if (actualCrc !== expectedCrc) {
            return {
                ok: false,
                expected: expectedCrc,
                actual: actualCrc,
                reason: 'Manifest line CRC32 mismatch'
            };
        }
    }

    try {
        const edit = JSON.parse(jsonPart);
        if (!edit || typeof edit !== 'object' || Array.isArray(edit)) {
            return {
                ok: false,
                expected: expectedCrc,
                actual: actualCrc,
                reason: 'Manifest line JSON is not an object'
            };
        }
        return { ok: true, edit };
    } catch (err) {
        return {
            ok: false,
            expected: expectedCrc,
            actual: actualCrc,
            reason: `Malformed JSON manifest line: ${err.message}`
        };
    }
}

/**
 * Read the complete byte contents of a FileHandle starting at offset 0.
 * @param {import('node:fs/promises').FileHandle} handle - Open readable FileHandle
 * @returns {Promise<Buffer>}
 */
export async function readBufferFromHandle(handle) {
    const stat = await handle.stat();
    if (stat.size === 0) {
        return Buffer.alloc(0);
    }
    const buf = Buffer.allocUnsafe(stat.size);
    let totalRead = 0;
    while (totalRead < stat.size) {
        // eslint-disable-next-line no-await-in-loop
        const { bytesRead } = await handle.read(buf, totalRead, stat.size - totalRead, totalRead);
        if (bytesRead === 0) {
            return buf.subarray(0, totalRead);
        }
        totalRead += bytesRead;
    }
    return buf;
}

/**
 * Open a manifest file in `'a+'` mode, cleaning up any stale `.tmp` file and
 * fsyncing the parent directory when the manifest is created for the first time.
 * @param {string} manifestPath - Target manifest path
 * @param {string} dirPath - Parent directory containing the manifest
 * @param {import('./env/RealEnv.js').RealEnv|import('./env/SimEnv.js').SimEnv} [env=defaultRealEnv] - Runtime environment
 * @returns {Promise<import('node:fs/promises').FileHandle>}
 */
export async function openManifestHandle(manifestPath, dirPath, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    await runtime.fs.unlink(`${manifestPath}.tmp`).catch(() => {});

    let existed = false;
    try {
        await runtime.fs.stat(manifestPath);
        existed = true;
    } catch (err) {
        if (err.code !== 'ENOENT') {
            throw err;
        }
    }

    const handle = await runtime.fs.open(manifestPath, 'a+');
    if (!existed) {
        await fsyncDirectory(dirPath, runtime);
    }
    return handle;
}

/**
 * Replay an append-only JSONL manifest, truncating and fsyncing an unterminated or
 * corrupt EOF tail while throwing `CorruptionError` if corruption occurs mid-file.
 * @param {import('node:fs/promises').FileHandle} handle - Open `'a+'` FileHandle
 * @param {string} manifestPath - File path for error diagnostics
 * @param {(edit: Object) => void} applyEdit - Callback invoked for each valid edit in order
 * @param {Object} [options={}]
 * @param {string} [options.section='manifest'] - Section name attached to `CorruptionError`
 * @param {string} [options.label='Manifest'] - Human-readable component label for log warnings
 * @returns {Promise<{ replayedCount: number, truncated: boolean }>}
 */
export async function replayJsonlManifest(handle, manifestPath, applyEdit, options = {}) {
    const section = options.section ?? 'manifest';
    const label = options.label ?? 'Manifest';
    const buf = await readBufferFromHandle(handle);
    if (buf.length === 0) {
        return { replayedCount: 0, truncated: false };
    }

    let cursor = 0;
    let lastValidOffset = 0;
    let replayedCount = 0;

    while (cursor < buf.length) {
        const nlIdx = buf.indexOf(0x0a, cursor);
        const hasNewline = nlIdx !== -1;
        const lineEnd = hasNewline ? nlIdx : buf.length;
        const nextCursor = hasNewline ? nlIdx + 1 : buf.length;
        const rawLine = buf.subarray(cursor, lineEnd).toString('utf8');
        const trimmed = rawLine.trim();

        if (!hasNewline) {
            // An unterminated final line indicates an interrupted append; truncate back to
            // the last newline-terminated edit so subsequent appends never concatenate onto it.
            console.warn(`${label}: truncating unterminated tail at byte ${lastValidOffset} in ${manifestPath}`);
            // eslint-disable-next-line no-await-in-loop
            await handle.truncate(lastValidOffset);
            // eslint-disable-next-line no-await-in-loop
            await handle.sync();
            return { replayedCount, truncated: true };
        }

        if (!trimmed) {
            lastValidOffset = nextCursor;
            cursor = nextCursor;
            continue;
        }

        const parsed = parseManifestLine(rawLine);
        if (!parsed.ok) {
            const remainingNonEmpty = buf.subarray(nextCursor).toString('utf8').trim().length > 0;
            if (remainingNonEmpty) {
                throw new CorruptionError(
                    manifestPath,
                    cursor,
                    parsed.expected,
                    parsed.actual,
                    section,
                    parsed.reason
                );
            }
            console.warn(`${label}: truncating corrupt EOF tail (${parsed.reason}) at byte ${lastValidOffset} in ${manifestPath}`);
            // eslint-disable-next-line no-await-in-loop
            await handle.truncate(lastValidOffset);
            // eslint-disable-next-line no-await-in-loop
            await handle.sync();
            return { replayedCount, truncated: true };
        }

        applyEdit(parsed.edit);
        replayedCount += 1;
        lastValidOffset = nextCursor;
        cursor = nextCursor;
    }

    return { replayedCount, truncated: false };
}

/**
 * Atomically rewrite a manifest snapshot via write-to-temp, fsync, close, rename,
 * directory fsync, and handle reopen.
 * @param {string} manifestPath - Target manifest file path
 * @param {Array<Object>} edits - Ordered snapshot edits to persist
 * @param {import('node:fs/promises').FileHandle|null} currentHandle - Currently open `'a+'` manifest handle
 * @param {string} dirPath - Parent directory containing the manifest
 * @param {((handle: import('node:fs/promises').FileHandle|null) => void)|null} [setHandle=null] - Optional handle setter invoked before/after swap
 * @param {import('./env/RealEnv.js').RealEnv|import('./env/SimEnv.js').SimEnv} [env=defaultRealEnv] - Runtime environment
 * @returns {Promise<import('node:fs/promises').FileHandle>} Reopened `'a+'` FileHandle for subsequent appends
 */
export async function writeManifestSnapshotAtomically(manifestPath, edits, currentHandle, dirPath, setHandle = null, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    const tmpPath = `${manifestPath}.tmp`;
    const payload = edits.length > 0
        ? Buffer.concat(edits.map((edit) => formatManifestLine(edit)))
        : Buffer.alloc(0);

    let tmpHandle = null;
    try {
        tmpHandle = await runtime.fs.open(tmpPath, 'w');
        if (payload.length > 0) {
            await writeAll(tmpHandle, payload, tmpPath);
        }
        await tmpHandle.sync();
        await tmpHandle.close();
        tmpHandle = null;
    } catch (err) {
        if (tmpHandle) {
            await tmpHandle.close().catch(() => {});
        }
        await runtime.fs.unlink(tmpPath).catch(() => {});
        throw err;
    }

    if (currentHandle) {
        await currentHandle.close();
        if (setHandle) {
            setHandle(null);
        }
    }
    let reopened = null;
    try {
        await runtime.fs.rename(tmpPath, manifestPath);
        await fsyncDirectory(dirPath, runtime);
    } catch (err) {
        await runtime.fs.unlink(tmpPath).catch(() => {});
        throw err;
    } finally {
        reopened = await runtime.fs.open(manifestPath, 'a+');
        if (setHandle) {
            setHandle(reopened);
        }
    }
    return reopened;
}
