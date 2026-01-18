/**
 * Maximum size in bytes for string values (TEXT, VARCHAR, CHAR).
 * This limit protects the LSM storage layer from pathologically large values.
 */
export const MAX_STRING_LENGTH = 16384;
