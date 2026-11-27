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

export const SSTABLE_LEGACY_MAGIC = 0x1234567890ABCDEfn;
export const SSTABLE_VERSIONED_MAGIC = 0x52454C5353544142n; // "RELSSTAB"
export const SSTABLE_LEGACY_FOOTER_SIZE = 24;
export const SSTABLE_VERSIONED_FOOTER_SIZE = 32;
export const SSTABLE_FORMAT_V1 = 1;
export const SSTABLE_FORMAT_V2 = 2;
export const SSTABLE_CURRENT_FORMAT_VERSION = SSTABLE_FORMAT_V2;
export const SSTABLE_MIN_SUPPORTED_VERSION = SSTABLE_FORMAT_V1;
export const SSTABLE_MAX_SUPPORTED_VERSION = SSTABLE_CURRENT_FORMAT_VERSION;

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
            throw new Error(
                `Corrupt SSTable footer checksum in ${filePath}: ` +
                `expected ${expectedCrc.toString(16)}, got ${actualCrc.toString(16)}`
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
