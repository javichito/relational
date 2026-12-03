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
export const BTREE_AM_OID = 403;
export const POSTGRES_ROLE_OID = 10;
export const DEFAULT_COLLATION_OID = 100;
export const C_COLLATION_OID = 950;
export const POSIX_COLLATION_OID = 951;
export const DEFAULT_TABLESPACE_OID = 1663;
export const GLOBAL_TABLESPACE_OID = 1664;

// Deterministic high-range offsets for synthetic catalog objects (PK indexes, constraints, defaults, sequences)
// so virtual pg_catalog rows have stable OIDs without mutating Catalog.nextOid or colliding with user OIDs.
export const PK_INDEX_OID_OFFSET = 1000000000;
export const CONSTRAINT_OID_OFFSET = 1100000000;
export const ATTRDEF_OID_OFFSET = 1200000000;
export const SEQUENCE_OID_OFFSET = 1300000000;
export const DATABASE_OID_BASE = 13400;
export const ROLE_OID_BASE = 14000;

export const WELL_KNOWN_SCHEMA_OIDS = Object.freeze({
    pg_catalog: PG_CATALOG_OID,
    public: PUBLIC_SCHEMA_OID,
    information_schema: INFORMATION_SCHEMA_OID
});

// Reserved OIDs (< FIRST_NORMAL_OID) for built-in virtual system tables
export const VIRTUAL_TABLE_OIDS = Object.freeze({
    'pg_catalog.pg_tablespace': 1213,
    'pg_catalog.pg_type': 1247,
    'pg_catalog.pg_attribute': 1249,
    'pg_catalog.pg_proc': 1255,
    'pg_catalog.pg_class': 1259,
    'pg_catalog.pg_auth_members': 1261,
    'pg_catalog.pg_database': 1262,
    'pg_catalog.pg_am': 2601,
    'pg_catalog.pg_attrdef': 2604,
    'pg_catalog.pg_constraint': 2606,
    'pg_catalog.pg_depend': 2608,
    'pg_catalog.pg_description': 2609,
    'pg_catalog.pg_index': 2610,
    'pg_catalog.pg_inherits': 2611,
    'pg_catalog.pg_namespace': 2615,
    'pg_catalog.pg_extension': 3079,
    'pg_catalog.pg_collation': 3456,
    'pg_catalog.pg_enum': 3501,
    'pg_catalog.pg_roles': 12054,
    'pg_catalog.pg_user': 12058,
    'pg_catalog.pg_settings': 12077,
    'pg_catalog.pg_tables': 12085,
    'pg_catalog.pg_indexes': 12086,
    'pg_catalog.pg_views': 12087,
    'pg_catalog.pg_sequences': 12088,
    'pg_catalog.pg_stats': 12089,
    'pg_catalog.pg_stat_archiver': 12200,
    'pg_catalog.pg_stat_bgwriter': 12201,
    'pg_catalog.pg_stat_database': 12202,
    'pg_catalog.pg_stat_database_conflicts': 12203,
    'pg_catalog.pg_stat_user_tables': 12204,
    'pg_catalog.pg_statio_user_tables': 12205,
    'pg_catalog.pg_stat_user_indexes': 12206,
    'pg_catalog.pg_statio_user_indexes': 12207,
    'pg_catalog.pg_stat_activity': 12208,
    'pg_catalog.pg_locks': 12209,
    'pg_catalog.pg_stat_replication': 12210,
    'pg_catalog.pg_stat_wal_receiver': 12211,
    'pg_catalog.pg_replication_slots': 12212,
    'information_schema.schemata': 13001,
    'information_schema.tables': 13002,
    'information_schema.columns': 13003,
    'information_schema.table_constraints': 13004,
    'information_schema.key_column_usage': 13005,
    'information_schema.referential_constraints': 13006,
    'information_schema.constraint_column_usage': 13007,
    'information_schema.check_constraints': 13008,
    'information_schema.views': 13009,
    'information_schema.sequences': 13010,
    'information_schema.table_privileges': 13011
});

// Reserved built-in type OIDs matching networking/pgwire/PgTypeOids.js
export const BUILTIN_TYPE_OIDS = Object.freeze({
    BOOLEAN: 16,
    BYTEA: 17,
    BIGINT: 20,
    SMALLINT: 21,
    INTEGER: 23,
    TEXT: 25,
    JSON: 114,
    JSON_ARRAY: 199,
    REAL: 700,
    DOUBLE_PRECISION: 701,
    BOOLEAN_ARRAY: 1000,
    BYTEA_ARRAY: 1001,
    CHAR_ARRAY: 1014,
    VARCHAR_ARRAY: 1015,
    SMALLINT_ARRAY: 1005,
    INTEGER_ARRAY: 1007,
    TEXT_ARRAY: 1009,
    BIGINT_ARRAY: 1016,
    REAL_ARRAY: 1021,
    DOUBLE_PRECISION_ARRAY: 1022,
    CHAR: 1042,
    VARCHAR: 1043,
    DATE: 1082,
    TIME: 1083,
    TIMESTAMP: 1114,
    TIMESTAMP_ARRAY: 1115,
    DATE_ARRAY: 1182,
    TIME_ARRAY: 1183,
    TIMESTAMPTZ: 1184,
    TIMESTAMPTZ_ARRAY: 1185,
    INTERVAL: 1186,
    INTERVAL_ARRAY: 1187,
    NUMERIC_ARRAY: 1231,
    NUMERIC: 1700,
    UUID: 2950,
    UUID_ARRAY: 2951,
    JSONB: 3802,
    JSONB_ARRAY: 3807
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

/**
 * Compute the deterministic synthetic OID for a table's primary-key index entry
 * in `pg_catalog.pg_class` and `pg_catalog.pg_index`.
 * @param {number} tableOid - Owning table OID
 * @returns {number}
 */
export function getSyntheticPkIndexOid(tableOid) {
    return PK_INDEX_OID_OFFSET + tableOid;
}

/**
 * Recover the owning table OID from a synthetic primary-key index OID, or null
 * if the given OID is not in the synthetic primary-key index range.
 * @param {number} indexOid - Candidate index OID
 * @returns {number|null}
 */
export function getTableOidFromSyntheticPkIndexOid(indexOid) {
    if (Number.isInteger(indexOid) && indexOid >= PK_INDEX_OID_OFFSET && indexOid < CONSTRAINT_OID_OFFSET) {
        return indexOid - PK_INDEX_OID_OFFSET;
    }
    return null;
}

/**
 * Compute a deterministic synthetic OID for a `pg_catalog.pg_constraint` row.
 * @param {number} tableOid - Owning table OID
 * @param {number} slot - Zero-based constraint slot within the table
 * @returns {number}
 */
export function getConstraintOid(tableOid, slot) {
    return CONSTRAINT_OID_OFFSET + tableOid * 64 + slot;
}

/**
 * Decode a synthetic `pg_catalog.pg_constraint` OID back into `{ tableOid, slot }`,
 * or return null when the OID is outside the synthetic constraint range.
 * @param {number} constraintOid - Candidate constraint OID
 * @returns {{ tableOid: number, slot: number }|null}
 */
export function decodeConstraintOid(constraintOid) {
    if (!Number.isInteger(constraintOid) || constraintOid < CONSTRAINT_OID_OFFSET || constraintOid >= ATTRDEF_OID_OFFSET) {
        return null;
    }
    const rel = constraintOid - CONSTRAINT_OID_OFFSET;
    return {
        tableOid: Math.floor(rel / 64),
        slot: rel % 64
    };
}

/**
 * Compute a deterministic synthetic OID for a `pg_catalog.pg_attrdef` row.
 * @param {number} tableOid - Owning table OID
 * @param {number} attnum - 1-based column ordinal position
 * @returns {number}
 */
export function getAttrdefOid(tableOid, attnum) {
    return ATTRDEF_OID_OFFSET + tableOid * 256 + attnum;
}

/**
 * Compute a deterministic synthetic OID for a sequence entry in `pg_catalog.pg_class`
 * and `pg_catalog.pg_depend` without mutating `Catalog.nextOid`.
 * @param {string} seqKey - Canonical `schema.sequence_name` key
 * @returns {number}
 */
export function getSequenceOid(seqKey) {
    let hash = 2166136261;
    const str = String(seqKey);
    for (let i = 0; i < str.length; i++) {
        hash ^= str.charCodeAt(i);
        hash = Math.imul(hash, 16777619);
    }
    return SEQUENCE_OID_OFFSET + ((hash >>> 0) % 90000000);
}
