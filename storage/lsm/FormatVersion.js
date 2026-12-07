const crcTable = new Int32Array(256);
for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) {
        c = (c & 1) ? (0xEDB88320 ^ (c >>> 1)) : (c >>> 1);
    }
    crcTable[i] = c;
}

/**
 * Compute an unsigned IEEE 802.3 CRC32 checksum over a Buffer.
 * @param {Buffer} buffer
 * @returns {number}
 */
export function crc32(buffer) {
    let crc = -1;
    for (let i = 0; i < buffer.length; i++) {
        crc = (crc >>> 8) ^ crcTable[(crc ^ buffer[i]) & 0xFF];
    }
    return (crc ^ -1) >>> 0;
}

/**
 * Error thrown when an on-disk storage file declares a format version outside
 * the range supported by this engine build.
 */
export class UnsupportedFormatVersionError extends Error {
    /**
     * @param {'SSTable'|'WAL'} fileKind - Storage file category
     * @param {string} filePath - File path being opened or written
     * @param {number} version - Encountered format version
     * @param {number} minSupportedVersion - Minimum supported version
     * @param {number} maxSupportedVersion - Maximum supported version
     */
    constructor(fileKind, filePath, version, minSupportedVersion, maxSupportedVersion) {
        super(
            `Unsupported ${fileKind} format version ${version} in ${filePath} ` +
            `(supported versions: ${minSupportedVersion}..${maxSupportedVersion}). ` +
            'Upgrade the database engine before opening newer data files.'
        );
        this.name = 'UnsupportedFormatVersionError';
        this.fileKind = fileKind;
        this.filePath = filePath;
        this.version = version;
        this.minSupportedVersion = minSupportedVersion;
        this.maxSupportedVersion = maxSupportedVersion;
    }
}

const SSTABLE_CORRUPTION_SECTIONS = new Set(['data block', 'index block', 'bloom filter', 'footer', 'compression']);

/**
 * Error thrown when an on-disk storage file checksum mismatch or structural corruption is detected.
 */
export class CorruptionError extends Error {
    /**
     * @param {string} file - Storage file path
     * @param {number} blockOffset - Byte offset of the corrupted section/block/record
     * @param {number|null} expected - Expected unsigned 32-bit CRC (or null if structural)
     * @param {number|null} actual - Computed unsigned 32-bit CRC (or null if structural)
     * @param {string} [section='data block'] - Corrupted storage section name
     * @param {string|null} [detail=null] - Additional structural error context
     */
    constructor(file, blockOffset, expected, actual, section = 'data block', detail = null) {
        const crcPart = expected !== null && expected !== undefined && actual !== null && actual !== undefined
            ? `expected CRC ${expected.toString(16).padStart(8, '0')}, got ${actual.toString(16).padStart(8, '0')}`
            : (detail || 'truncated or structurally corrupt block');
        const detailSuffix = detail && expected !== null && expected !== undefined && actual !== null && actual !== undefined
            ? ` (${detail})`
            : '';
        const prefix = SSTABLE_CORRUPTION_SECTIONS.has(section)
            ? 'SSTable corruption detected'
            : 'Storage corruption detected';
        super(`${prefix} in ${file} (${section}) at offset ${blockOffset}: ${crcPart}${detailSuffix}`);
        this.name = 'CorruptionError';
        this.file = file;
        this.blockOffset = blockOffset;
        this.expected = expected ?? null;
        this.actual = actual ?? null;
        this.section = section;
    }
}

export const SSTABLE_LEGACY_MAGIC = 0x1234567890ABCDEfn;
export const SSTABLE_VERSIONED_MAGIC = 0x52454C5353544142n; // "RELSSTAB"
export const SSTABLE_LEGACY_FOOTER_SIZE = 24;
export const SSTABLE_VERSIONED_FOOTER_SIZE = 32;
export const SSTABLE_FORMAT_V1 = 1;
export const SSTABLE_FORMAT_V2 = 2;
export const SSTABLE_FORMAT_V3 = 3;
export const SSTABLE_CURRENT_FORMAT_VERSION = SSTABLE_FORMAT_V3;
export const SSTABLE_MIN_SUPPORTED_VERSION = SSTABLE_FORMAT_V1;
export const SSTABLE_MAX_SUPPORTED_VERSION = SSTABLE_CURRENT_FORMAT_VERSION;
export const SSTABLE_BLOCK_TYPE_UNCOMPRESSED = 0x00;
export const SSTABLE_BLOCK_TYPE_DEFLATE = 0x01;
export const SSTABLE_BLOCK_TYPE_ZSTD = 0x03;
export const SSTABLE_DATA_BLOCK_TRAILER_SIZE = 5; // [BlockType: 1][CRC32: 4 BE]
export const SSTABLE_SECTION_CRC_SIZE = 4; // [CRC32: 4 BE]
export const SSTABLE_FLAG_BLOOM_V2 = 0x01;

/**
 * Serialize an SSTable footer for the requested format version.
 * Version 1 uses the legacy 24-byte layout; version 2 uses a 32-byte CRC-protected layout.
 * @param {Object} params
 * @param {number} params.indexOffset - Byte offset of the sparse block index
 * @param {number} params.bloomOffset - Byte offset of the Bloom filter
 * @param {number} [params.version=SSTABLE_CURRENT_FORMAT_VERSION] - Target SSTable format version
 * @param {number} [params.flags=0] - Version 2 format capability flags
 * @returns {Buffer}
 */
export function encodeSstableFooter({
    indexOffset,
    bloomOffset,
    version = SSTABLE_CURRENT_FORMAT_VERSION,
    flags = 0
}) {
    if (
        !Number.isInteger(version) ||
        version < SSTABLE_MIN_SUPPORTED_VERSION ||
        version > SSTABLE_MAX_SUPPORTED_VERSION
    ) {
        throw new UnsupportedFormatVersionError(
            'SSTable',
            '<memory>',
            version,
            SSTABLE_MIN_SUPPORTED_VERSION,
            SSTABLE_MAX_SUPPORTED_VERSION
        );
    }

    if (version === SSTABLE_FORMAT_V1) {
        const footer = Buffer.alloc(SSTABLE_LEGACY_FOOTER_SIZE);
        footer.writeBigUInt64BE(BigInt(indexOffset), 0);
        footer.writeBigUInt64BE(BigInt(bloomOffset), 8);
        footer.writeBigUInt64BE(SSTABLE_LEGACY_MAGIC, 16);
        return footer;
    }

    // Version 2 layout: [IndexOffset:8][BloomOffset:8][Version:1][Flags:1][Reserved:2][CRC32:4][Magic:8]
    const footer = Buffer.alloc(SSTABLE_VERSIONED_FOOTER_SIZE);
    footer.writeBigUInt64BE(BigInt(indexOffset), 0);
    footer.writeBigUInt64BE(BigInt(bloomOffset), 8);
    footer.writeUInt8(version, 16);
    footer.writeUInt8(flags & 0xFF, 17);
    footer.writeUInt16BE(0, 18);
    const checksum = crc32(footer.subarray(0, 20));
    footer.writeUInt32BE(checksum, 20);
    footer.writeBigUInt64BE(SSTABLE_VERSIONED_MAGIC, 24);
    return footer;
}

/**
 * Decode an SSTable footer from the trailing bytes of an `.sst` file, supporting
 * both legacy unversioned (v1) and explicitly versioned (v2+) footers.
 * @param {Buffer} tailBuf - Buffer covering the end of the SSTable file
 * @param {number} fileSize - Total file size in bytes
 * @param {string} [filePath='<sstable>'] - File path for diagnostics
 * @returns {{ version: number, flags: number, indexOffset: number, bloomOffset: number, footerSize: number }}
 */
export function decodeSstableFooter(tailBuf, fileSize, filePath = '<sstable>') {
    if (tailBuf.length < 8) {
        throw new Error(`SSTable too small/corrupt: ${filePath}`);
    }

    const magic = tailBuf.readBigUInt64BE(tailBuf.length - 8);

    if (magic === SSTABLE_VERSIONED_MAGIC) {
        if (fileSize < SSTABLE_VERSIONED_FOOTER_SIZE || tailBuf.length < SSTABLE_VERSIONED_FOOTER_SIZE) {
            throw new Error(`SSTable too small/corrupt: ${filePath}`);
        }
        const footer = tailBuf.subarray(tailBuf.length - SSTABLE_VERSIONED_FOOTER_SIZE);
        const expectedCrc = footer.readUInt32BE(20);
        const actualCrc = crc32(footer.subarray(0, 20));
        if (expectedCrc !== actualCrc) {
            throw new CorruptionError(
                filePath,
                fileSize - SSTABLE_VERSIONED_FOOTER_SIZE,
                expectedCrc,
                actualCrc,
                'footer',
                'Corrupt SSTable footer checksum'
            );
        }

        const version = footer.readUInt8(16);
        const flags = footer.readUInt8(17);
        if (version < SSTABLE_FORMAT_V2 || version > SSTABLE_MAX_SUPPORTED_VERSION) {
            throw new UnsupportedFormatVersionError(
                'SSTable',
                filePath,
                version,
                SSTABLE_MIN_SUPPORTED_VERSION,
                SSTABLE_MAX_SUPPORTED_VERSION
            );
        }

        return {
            version,
            flags,
            indexOffset: Number(footer.readBigUInt64BE(0)),
            bloomOffset: Number(footer.readBigUInt64BE(8)),
            footerSize: SSTABLE_VERSIONED_FOOTER_SIZE
        };
    }

    if (magic === SSTABLE_LEGACY_MAGIC) {
        if (fileSize < SSTABLE_LEGACY_FOOTER_SIZE || tailBuf.length < SSTABLE_LEGACY_FOOTER_SIZE) {
            throw new Error(`SSTable too small/corrupt: ${filePath}`);
        }
        const footer = tailBuf.subarray(tailBuf.length - SSTABLE_LEGACY_FOOTER_SIZE);
        return {
            version: SSTABLE_FORMAT_V1,
            flags: 0,
            indexOffset: Number(footer.readBigUInt64BE(0)),
            bloomOffset: Number(footer.readBigUInt64BE(8)),
            footerSize: SSTABLE_LEGACY_FOOTER_SIZE
        };
    }

    throw new Error('Invalid SSTable magic number');
}

/**
 * Append a 1-byte block type tag and 4-byte CRC32 checksum trailer to an SSTable data block payload.
 * @param {Buffer} payloadBuf - Serialized block payload
 * @param {number} [blockType=SSTABLE_BLOCK_TYPE_UNCOMPRESSED] - Block encoding/compression byte
 * @returns {Buffer}
 */
export function frameSstableDataBlock(payloadBuf, blockType = SSTABLE_BLOCK_TYPE_UNCOMPRESSED) {
    const framed = Buffer.allocUnsafe(payloadBuf.length + SSTABLE_DATA_BLOCK_TRAILER_SIZE);
    payloadBuf.copy(framed, 0);
    framed.writeUInt8(blockType & 0xFF, payloadBuf.length);
    const checksum = crc32(framed.subarray(0, payloadBuf.length + 1));
    framed.writeUInt32BE(checksum, payloadBuf.length + 1);
    return framed;
}

/**
 * Append a trailing 4-byte CRC32 checksum to an SSTable section buffer (index or bloom filter).
 * @param {Buffer} payloadBuf - Serialized section payload
 * @returns {Buffer}
 */
export function appendSectionChecksum(payloadBuf) {
    const out = Buffer.allocUnsafe(payloadBuf.length + SSTABLE_SECTION_CRC_SIZE);
    payloadBuf.copy(out, 0);
    out.writeUInt32BE(crc32(payloadBuf), payloadBuf.length);
    return out;
}

/**
 * Verify the trailing 4-byte CRC32 checksum of an SSTable section buffer and return the payload slice.
 * Logs full context to stderr and throws `CorruptionError` on truncation or checksum mismatch.
 * @param {Buffer} buf - Section buffer including trailing CRC32
 * @param {string} filePath - SSTable file path for diagnostics
 * @param {number} sectionOffset - Starting byte offset of this section in the file
 * @param {string} sectionName - Human-readable section identifier
 * @returns {Buffer}
 */
export function verifySectionChecksum(buf, filePath, sectionOffset, sectionName) {
    if (buf.length < SSTABLE_SECTION_CRC_SIZE) {
        const err = new CorruptionError(
            filePath,
            sectionOffset,
            null,
            null,
            sectionName,
            `truncated section (${buf.length} bytes)`
        );
        console.error(err.message);
        throw err;
    }

    const payload = buf.subarray(0, buf.length - SSTABLE_SECTION_CRC_SIZE);
    const expected = buf.readUInt32BE(buf.length - SSTABLE_SECTION_CRC_SIZE);
    const actual = crc32(payload);
    if (expected !== actual) {
        const err = new CorruptionError(filePath, sectionOffset, expected, actual, sectionName);
        console.error(err.message);
        throw err;
    }
    return payload;
}

export const WAL_HEADER_MAGIC = Buffer.from('RWAL', 'ascii');
export const WAL_HEADER_SIZE = 8; // [Magic:4 "RWAL"][Version:1][Flags:1][Reserved:2]
export const WAL_FORMAT_V1 = 1;
export const WAL_FORMAT_V2 = 2;
export const WAL_CURRENT_FORMAT_VERSION = WAL_FORMAT_V2;
export const WAL_MIN_SUPPORTED_VERSION = WAL_FORMAT_V1;
export const WAL_MAX_SUPPORTED_VERSION = WAL_CURRENT_FORMAT_VERSION;

/**
 * Serialize an 8-byte WAL file header for version 2+ logs.
 * @param {number} [version=WAL_CURRENT_FORMAT_VERSION] - WAL format version (`>= 2`)
 * @param {number} [flags=0] - Format capability flags
 * @returns {Buffer}
 */
export function encodeWalHeader(version = WAL_CURRENT_FORMAT_VERSION, flags = 0) {
    if (!Number.isInteger(version) || version < WAL_FORMAT_V2 || version > WAL_MAX_SUPPORTED_VERSION) {
        throw new UnsupportedFormatVersionError(
            'WAL',
            '<memory>',
            version,
            WAL_MIN_SUPPORTED_VERSION,
            WAL_MAX_SUPPORTED_VERSION
        );
    }

    const header = Buffer.alloc(WAL_HEADER_SIZE);
    WAL_HEADER_MAGIC.copy(header, 0);
    header.writeUInt8(version, 4);
    header.writeUInt8(flags & 0xFF, 5);
    header.writeUInt16BE(0, 6);
    return header;
}

/**
 * Inspect leading WAL bytes to determine whether the file begins with an explicit
 * `"RWAL"` version header (v2+) or starts directly with a legacy v1 record.
 * Byte 0 of `"RWAL"` is `0x52`, which is disjoint from legacy record type bytes `0..3`.
 * @param {Buffer} buf - Leading bytes from offset 0 of a WAL file
 * @param {string} [filePath='<wal>'] - WAL path for diagnostics
 * @returns {{ hasHeader: boolean, incomplete: boolean, version: number|null, flags: number, headerSize: number }}
 */
export function inspectWalHeader(buf, filePath = '<wal>') {
    if (buf.length === 0) {
        return { hasHeader: false, incomplete: true, version: null, flags: 0, headerSize: 0 };
    }

    if (buf[0] !== WAL_HEADER_MAGIC[0]) {
        return {
            hasHeader: false,
            incomplete: false,
            version: WAL_FORMAT_V1,
            flags: 0,
            headerSize: 0
        };
    }

    const magicPrefixLen = Math.min(buf.length, WAL_HEADER_MAGIC.length);
    if (!buf.subarray(0, magicPrefixLen).equals(WAL_HEADER_MAGIC.subarray(0, magicPrefixLen))) {
        return {
            hasHeader: false,
            incomplete: false,
            version: WAL_FORMAT_V1,
            flags: 0,
            headerSize: 0
        };
    }

    if (buf.length < WAL_HEADER_SIZE) {
        return { hasHeader: false, incomplete: true, version: null, flags: 0, headerSize: 0 };
    }

    const version = buf.readUInt8(4);
    const flags = buf.readUInt8(5);
    if (version === 0 && flags === 0 && buf.readUInt16BE(6) === 0) {
        // A torn write during the very first append can leave "RWAL" followed by zeroed header bytes;
        // treat it as an incomplete header so recovery truncates the torn tail back to 0 bytes.
        return { hasHeader: false, incomplete: true, version: null, flags: 0, headerSize: 0 };
    }
    if (version < WAL_FORMAT_V2 || version > WAL_MAX_SUPPORTED_VERSION) {
        throw new UnsupportedFormatVersionError(
            'WAL',
            filePath,
            version,
            WAL_MIN_SUPPORTED_VERSION,
            WAL_MAX_SUPPORTED_VERSION
        );
    }

    return {
        hasHeader: true,
        incomplete: false,
        version,
        flags,
        headerSize: WAL_HEADER_SIZE
    };
}
