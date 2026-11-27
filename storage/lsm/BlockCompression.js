import zlib from 'node:zlib';
import {
    CorruptionError,
    SSTABLE_BLOCK_TYPE_UNCOMPRESSED,
    SSTABLE_BLOCK_TYPE_DEFLATE,
    SSTABLE_BLOCK_TYPE_ZSTD
} from './FormatVersion.js';

export const COMPRESSION_NONE = 'none';
export const COMPRESSION_DEFLATE = 'deflate';
export const COMPRESSION_ZSTD = 'zstd';
export const VALID_COMPRESSION_ALGORITHMS = new Set([
    COMPRESSION_NONE,
    COMPRESSION_DEFLATE,
    COMPRESSION_ZSTD
]);

export const DEFAULT_SSTABLE_COMPRESSION = COMPRESSION_ZSTD;
export const DEFAULT_ZSTD_LEVEL = 3;
export const DEFAULT_DEFLATE_LEVEL = 1;
export const DEFAULT_MIN_COMPRESSION_RATIO = 0.9;
export const MAX_UNCOMPRESSED_BLOCK_BYTES = 64 * 1024 * 1024; // 64 MB bomb guard

const COMPRESSED_LENGTH_PREFIX_BYTES = 4;

/**
 * Validate and normalize SSTable block compression settings.
 * @param {Object} [options]
 * @param {string} [options.compression=DEFAULT_SSTABLE_COMPRESSION] - `'none' | 'deflate' | 'zstd'`
 * @param {number} [options.compressionLevel] - Algorithm-specific compression level
 * @param {number} [options.minCompressionRatio=DEFAULT_MIN_COMPRESSION_RATIO] - Maximum encoded/raw byte ratio `(0, 1]` before skipping compression
 * @returns {{ compression: 'none'|'deflate'|'zstd', compressionLevel: number, minCompressionRatio: number }}
 */
export function normalizeCompressionConfig(options = {}) {
    const rawAlg = options.compression === undefined || options.compression === null || String(options.compression).trim() === ''
        ? DEFAULT_SSTABLE_COMPRESSION
        : String(options.compression).trim().toLowerCase();

    if (!VALID_COMPRESSION_ALGORITHMS.has(rawAlg)) {
        throw new Error(
            `Invalid SSTable compression "${options.compression}": expected one of none, deflate, zstd`
        );
    }

    let level;
    if (options.compressionLevel === undefined || options.compressionLevel === null || String(options.compressionLevel).trim() === '') {
        level = rawAlg === COMPRESSION_DEFLATE ? DEFAULT_DEFLATE_LEVEL : DEFAULT_ZSTD_LEVEL;
    } else {
        const parsed = typeof options.compressionLevel === 'number'
            ? options.compressionLevel
            : Number(String(options.compressionLevel).trim());
        if (!Number.isInteger(parsed)) {
            throw new Error(`Invalid compressionLevel "${options.compressionLevel}": expected an integer`);
        }
        if (rawAlg === COMPRESSION_ZSTD && (parsed < 1 || parsed > 22)) {
            throw new Error(`Invalid zstd compressionLevel "${parsed}": expected integer 1..22`);
        }
        if (rawAlg === COMPRESSION_DEFLATE && (parsed < 1 || parsed > 9)) {
            throw new Error(`Invalid deflate compressionLevel "${parsed}": expected integer 1..9`);
        }
        if (rawAlg === COMPRESSION_NONE && (parsed < 0 || parsed > 22)) {
            throw new Error(`Invalid compressionLevel "${parsed}"`);
        }
        level = parsed;
    }

    let ratio = DEFAULT_MIN_COMPRESSION_RATIO;
    if (options.minCompressionRatio !== undefined && options.minCompressionRatio !== null && String(options.minCompressionRatio).trim() !== '') {
        const parsedRatio = typeof options.minCompressionRatio === 'number'
            ? options.minCompressionRatio
            : Number(String(options.minCompressionRatio).trim());
        if (!Number.isFinite(parsedRatio) || parsedRatio <= 0 || parsedRatio > 1) {
            throw new Error(
                `Invalid minCompressionRatio "${options.minCompressionRatio}": expected number in (0, 1]`
            );
        }
        ratio = parsedRatio;
    }

    return {
        compression: /** @type {'none'|'deflate'|'zstd'} */ (rawAlg),
        compressionLevel: level,
        minCompressionRatio: ratio
    };
}

/**
 * Conditionally compress a serialized SSTable data block, prepending the 4-byte
 * big-endian uncompressed length when compression beats `config.minCompressionRatio`.
 * Falls back to `SSTABLE_BLOCK_TYPE_UNCOMPRESSED` when savings are insufficient.
 * @param {Buffer} rawBuf - Serialized uncompressed data block entries
 * @param {{ compression: string, compressionLevel: number, minCompressionRatio: number }} config
 * @returns {{ data: Buffer, blockType: number, compressed: boolean }}
 */
export function compressBlock(rawBuf, config) {
    if (!config || config.compression === COMPRESSION_NONE || rawBuf.length === 0) {
        return {
            data: rawBuf,
            blockType: SSTABLE_BLOCK_TYPE_UNCOMPRESSED,
            compressed: false
        };
    }

    let compressed;
    let blockType;
    if (config.compression === COMPRESSION_ZSTD) {
        compressed = zlib.zstdCompressSync(rawBuf, {
            params: { [zlib.constants.ZSTD_c_compressionLevel]: config.compressionLevel }
        });
        blockType = SSTABLE_BLOCK_TYPE_ZSTD;
    } else if (config.compression === COMPRESSION_DEFLATE) {
        compressed = zlib.deflateRawSync(rawBuf, { level: config.compressionLevel });
        blockType = SSTABLE_BLOCK_TYPE_DEFLATE;
    } else {
        throw new Error(`Unsupported SSTable compression algorithm "${config.compression}"`);
    }

    // Account for the 4-byte uncompressed size prefix so adaptive fallback never inflates disk size.
    const framedCompressedSize = compressed.length + COMPRESSED_LENGTH_PREFIX_BYTES;
    const maxBeneficialSize = Math.floor(rawBuf.length * config.minCompressionRatio);
    if (framedCompressedSize < maxBeneficialSize) {
        const out = Buffer.allocUnsafe(framedCompressedSize);
        out.writeUInt32BE(rawBuf.length, 0);
        compressed.copy(out, COMPRESSED_LENGTH_PREFIX_BYTES);
        return {
            data: out,
            blockType,
            compressed: true
        };
    }

    return {
        data: rawBuf,
        blockType: SSTABLE_BLOCK_TYPE_UNCOMPRESSED,
        compressed: false
    };
}

/**
 * Decode and decompress an SSTable data block payload after CRC32 verification.
 * Enforces `MAX_UNCOMPRESSED_BLOCK_BYTES` and exact length checks to reject malformed payloads.
 * @param {Buffer} payloadBuf - Verified payload bytes (excluding trailer)
 * @param {number} blockType - Format block type byte (`0x00`, `0x01`, or `0x03`)
 * @param {string} [filePath='<sstable>'] - SSTable path for diagnostics
 * @param {number} [blockOffset=0] - File byte offset of the block
 * @returns {Buffer} Uncompressed serialized block entries
 */
export function decompressBlock(payloadBuf, blockType, filePath = '<sstable>', blockOffset = 0) {
    if (blockType === SSTABLE_BLOCK_TYPE_UNCOMPRESSED) {
        return payloadBuf;
    }

    if (blockType !== SSTABLE_BLOCK_TYPE_DEFLATE && blockType !== SSTABLE_BLOCK_TYPE_ZSTD) {
        const err = new CorruptionError(
            filePath,
            blockOffset,
            null,
            null,
            'data block',
            `unsupported block type 0x${blockType.toString(16)}`
        );
        console.error(err.message);
        throw err;
    }

    if (payloadBuf.length < COMPRESSED_LENGTH_PREFIX_BYTES) {
        const err = new CorruptionError(
            filePath,
            blockOffset,
            null,
            null,
            'data block',
            `truncated compressed block (${payloadBuf.length} bytes)`
        );
        console.error(err.message);
        throw err;
    }

    const uncompressedLen = payloadBuf.readUInt32BE(0);
    if (uncompressedLen > MAX_UNCOMPRESSED_BLOCK_BYTES) {
        const err = new CorruptionError(
            filePath,
            blockOffset,
            null,
            null,
            'data block',
            `uncompressed block length ${uncompressedLen} exceeds limit ${MAX_UNCOMPRESSED_BLOCK_BYTES}`
        );
        console.error(err.message);
        throw err;
    }

    const compressedData = payloadBuf.subarray(COMPRESSED_LENGTH_PREFIX_BYTES);
    let result;
    try {
        if (blockType === SSTABLE_BLOCK_TYPE_ZSTD) {
            result = zlib.zstdDecompressSync(compressedData, { maxOutputLength: uncompressedLen });
        } else {
            result = zlib.inflateRawSync(compressedData, { maxOutputLength: uncompressedLen });
        }
    } catch (cause) {
        const err = new CorruptionError(
            filePath,
            blockOffset,
            null,
            null,
            'data block',
            `block decompression failed: ${cause.message}`
        );
        console.error(err.message);
        throw err;
    }

    if (result.length !== uncompressedLen) {
        const err = new CorruptionError(
            filePath,
            blockOffset,
            null,
            null,
            'data block',
            `decompressed length mismatch (expected ${uncompressedLen}, got ${result.length})`
        );
        console.error(err.message);
        throw err;
    }

    return result;
}
