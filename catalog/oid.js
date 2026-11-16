/**
 * Well-known OID constants and helpers matching PostgreSQL's OID namespace.
 *
 * OIDs below FIRST_NORMAL_OID (16384) are reserved for built-in system schemas,
 * types, and catalog objects so user-created objects never collide with them.
 */

export const FIRST_NORMAL_OID = 16384;

export const PG_CATALOG_OID = 11;
export const PUBLIC_SCHEMA_OID = 2200;
export const INFORMATION_SCHEMA_OID = 13000;

export const WELL_KNOWN_SCHEMA_OIDS = Object.freeze({
    pg_catalog: PG_CATALOG_OID,
    public: PUBLIC_SCHEMA_OID,
    information_schema: INFORMATION_SCHEMA_OID
});

// Reserved OIDs (< FIRST_NORMAL_OID) for built-in virtual system tables
export const VIRTUAL_TABLE_OIDS = Object.freeze({
    'pg_catalog.pg_type': 1247,
    'pg_catalog.pg_attribute': 1249,
    'pg_catalog.pg_class': 1259,
    'pg_catalog.pg_index': 2610,
    'pg_catalog.pg_namespace': 2615,
    'pg_catalog.pg_tables': 12085,
    'information_schema.schemata': 13001,
    'information_schema.tables': 13002,
    'information_schema.columns': 13003
});

// Reserved built-in type OIDs matching networking/pgwire/PgTypeOids.js
export const BUILTIN_TYPE_OIDS = Object.freeze({
    BOOLEAN: 16,
    BIGINT: 20,
    SMALLINT: 21,
    INTEGER: 23,
    TEXT: 25,
    REAL: 700,
    DOUBLE_PRECISION: 701,
    CHAR: 1042,
    VARCHAR: 1043,
    DATE: 1082,
    TIME: 1083,
    TIMESTAMP: 1114,
    TIMESTAMPTZ: 1184,
    INTERVAL: 1186,
    NUMERIC: 1700
});

/**
 * Return the reserved OID for a built-in schema name, or null for user schemas.
 * @param {string} schemaName - Schema name to look up
 * @returns {number|null}
 */
export function getWellKnownSchemaOid(schemaName) {
    return Object.hasOwn(WELL_KNOWN_SCHEMA_OIDS, schemaName)
        ? WELL_KNOWN_SCHEMA_OIDS[schemaName]
        : null;
}

/**
 * Return true if the OID is in the user-allocated range (>= FIRST_NORMAL_OID).
 * @param {number} oid - Object identifier
 * @returns {boolean}
 */
export function isNormalOid(oid) {
    return Number.isInteger(oid) && oid >= FIRST_NORMAL_OID;
}

/**
 * Return true if the OID is in the reserved system range (1..16383).
 * @param {number} oid - Object identifier
 * @returns {boolean}
 */
export function isSystemOid(oid) {
    return Number.isInteger(oid) && oid > 0 && oid < FIRST_NORMAL_OID;
}
