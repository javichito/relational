/**
 * Maximum size in bytes for string values (TEXT, VARCHAR, CHAR).
 * Backed by WiscKey/TOAST out-of-line blob storage while remaining safely bounded
 * inside WAL records and PgWire wire frames.
 */
export const MAX_STRING_LENGTH = 16 * 1024 * 1024;

/**
 * Maximum declared character length specifier for VARCHAR(n) and CHAR(n),
 * matching PostgreSQL's 10MB limit (10485760).
 */
export const MAX_VARCHAR_LENGTH = 10 * 1024 * 1024;

/**
 * Minimum encoded value size in bytes before WiscKey/TOAST storage externalizes
 * a value into an immutable `.blob` file instead of keeping it inline in an SSTable.
 */
export const DEFAULT_MIN_BLOB_SIZE = 4096;
