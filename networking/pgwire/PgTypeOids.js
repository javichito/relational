/**
 * PostgreSQL type OID mapping for the pgwire protocol layer.
 *
 * Maps internal SQL type names to their PostgreSQL catalog equivalents,
 * including the OID, internal storage size (typeLen), and type modifier
 * (typeMod). These values are sent in RowDescription messages so that
 * client libraries (e.g. node-postgres) can deserialise column values
 * into their correct native types instead of treating everything as TEXT.
 *
 * Reference: https://www.postgresql.org/docs/current/catalog-pg-type.html
 */

const PG_TYPE_MAP = new Map([
    // Integer family
    ['SMALLINT',          { typeOid: 21,   typeLen: 2,   typeMod: -1 }],
    ['INTEGER',           { typeOid: 23,   typeLen: 4,   typeMod: -1 }],
    ['INT',               { typeOid: 23,   typeLen: 4,   typeMod: -1 }],
    ['BIGINT',            { typeOid: 20,   typeLen: 8,   typeMod: -1 }],

    // Floating point
    ['REAL',              { typeOid: 700,  typeLen: 4,   typeMod: -1 }],
    ['FLOAT4',            { typeOid: 700,  typeLen: 4,   typeMod: -1 }],
    ['DOUBLE PRECISION',  { typeOid: 701,  typeLen: 8,   typeMod: -1 }],
    ['FLOAT',             { typeOid: 701,  typeLen: 8,   typeMod: -1 }],
    ['FLOAT8',            { typeOid: 701,  typeLen: 8,   typeMod: -1 }],
    ['DOUBLE',            { typeOid: 701,  typeLen: 8,   typeMod: -1 }],

    // Arbitrary precision
    ['NUMERIC',           { typeOid: 1700, typeLen: -1,  typeMod: -1 }],
    ['DECIMAL',           { typeOid: 1700, typeLen: -1,  typeMod: -1 }],

    // Text family
    ['TEXT',              { typeOid: 25,   typeLen: -1,  typeMod: -1 }],
    ['STRING',            { typeOid: 25,   typeLen: -1,  typeMod: -1 }],
    ['VARCHAR',           { typeOid: 1043, typeLen: -1,  typeMod: -1 }],
    ['CHARACTER VARYING', { typeOid: 1043, typeLen: -1,  typeMod: -1 }],
    ['CHAR',              { typeOid: 1042, typeLen: -1,  typeMod: -1 }],
    ['BPCHAR',            { typeOid: 1042, typeLen: -1,  typeMod: -1 }],
    ['CHARACTER',         { typeOid: 1042, typeLen: -1,  typeMod: -1 }],

    // Boolean
    ['BOOLEAN',           { typeOid: 16,   typeLen: 1,   typeMod: -1 }],

    // Binary / UUID / JSON
    ['BYTEA',             { typeOid: 17,   typeLen: -1,  typeMod: -1 }],
    ['JSON',              { typeOid: 114,  typeLen: -1,  typeMod: -1 }],
    ['UUID',              { typeOid: 2950, typeLen: 16,  typeMod: -1 }],
    ['JSONB',             { typeOid: 3802, typeLen: -1,  typeMod: -1 }],

    // Array types
    ['BOOLEAN[]',         { typeOid: 1000, typeLen: -1,  typeMod: -1 }],
    ['BOOL[]',            { typeOid: 1000, typeLen: -1,  typeMod: -1 }],
    ['BYTEA[]',           { typeOid: 1001, typeLen: -1,  typeMod: -1 }],
    ['SMALLINT[]',        { typeOid: 1005, typeLen: -1,  typeMod: -1 }],
    ['INT2[]',            { typeOid: 1005, typeLen: -1,  typeMod: -1 }],
    ['INTEGER[]',         { typeOid: 1007, typeLen: -1,  typeMod: -1 }],
    ['INT[]',             { typeOid: 1007, typeLen: -1,  typeMod: -1 }],
    ['INT4[]',            { typeOid: 1007, typeLen: -1,  typeMod: -1 }],
    ['TEXT[]',            { typeOid: 1009, typeLen: -1,  typeMod: -1 }],
    ['STRING[]',          { typeOid: 1009, typeLen: -1,  typeMod: -1 }],
    ['CHAR[]',            { typeOid: 1014, typeLen: -1,  typeMod: -1 }],
    ['BPCHAR[]',          { typeOid: 1014, typeLen: -1,  typeMod: -1 }],
    ['CHARACTER[]',       { typeOid: 1014, typeLen: -1,  typeMod: -1 }],
    ['VARCHAR[]',         { typeOid: 1015, typeLen: -1,  typeMod: -1 }],
    ['CHARACTER VARYING[]', { typeOid: 1015, typeLen: -1, typeMod: -1 }],
    ['BIGINT[]',          { typeOid: 1016, typeLen: -1,  typeMod: -1 }],
    ['INT8[]',            { typeOid: 1016, typeLen: -1,  typeMod: -1 }],
    ['REAL[]',            { typeOid: 1021, typeLen: -1,  typeMod: -1 }],
    ['FLOAT4[]',          { typeOid: 1021, typeLen: -1,  typeMod: -1 }],
    ['DOUBLE PRECISION[]', { typeOid: 1022, typeLen: -1, typeMod: -1 }],
    ['FLOAT[]',           { typeOid: 1022, typeLen: -1,  typeMod: -1 }],
    ['FLOAT8[]',          { typeOid: 1022, typeLen: -1,  typeMod: -1 }],
    ['DOUBLE[]',          { typeOid: 1022, typeLen: -1,  typeMod: -1 }],
    ['TIMESTAMP[]',       { typeOid: 1115, typeLen: -1,  typeMod: -1 }],
    ['DATE[]',            { typeOid: 1182, typeLen: -1,  typeMod: -1 }],
    ['TIME[]',            { typeOid: 1183, typeLen: -1,  typeMod: -1 }],
    ['TIMESTAMPTZ[]',     { typeOid: 1185, typeLen: -1,  typeMod: -1 }],
    ['INTERVAL[]',        { typeOid: 1187, typeLen: -1,  typeMod: -1 }],
    ['NUMERIC[]',         { typeOid: 1231, typeLen: -1,  typeMod: -1 }],
    ['DECIMAL[]',         { typeOid: 1231, typeLen: -1,  typeMod: -1 }],
    ['JSON[]',            { typeOid: 199,  typeLen: -1,  typeMod: -1 }],
    ['UUID[]',            { typeOid: 2951, typeLen: -1,  typeMod: -1 }],
    ['JSONB[]',           { typeOid: 3807, typeLen: -1,  typeMod: -1 }],

    // Temporal
    ['DATE',              { typeOid: 1082, typeLen: 4,   typeMod: -1 }],
    ['TIME',              { typeOid: 1083, typeLen: 8,   typeMod: -1 }],
    ['TIMESTAMP',         { typeOid: 1114, typeLen: 8,   typeMod: -1 }],
    ['TIMESTAMPTZ',       { typeOid: 1184, typeLen: 8,   typeMod: -1 }],
    ['INTERVAL',          { typeOid: 1186, typeLen: 16,  typeMod: -1 }],
]);

const DEFAULT_DESCRIPTOR = Object.freeze({ typeOid: 25, typeLen: -1, typeMod: -1 });

const OID_TO_INTERNAL_TYPE = new Map([
    [16,   'BOOLEAN'],
    [17,   'BYTEA'],
    [20,   'BIGINT'],
    [21,   'SMALLINT'],
    [23,   'INTEGER'],
    [25,   'TEXT'],
    [114,  'JSON'],
    [199,  'JSON[]'],
    [700,  'REAL'],
    [701,  'DOUBLE PRECISION'],
    [1000, 'BOOLEAN[]'],
    [1001, 'BYTEA[]'],
    [1005, 'SMALLINT[]'],
    [1007, 'INTEGER[]'],
    [1009, 'TEXT[]'],
    [1014, 'CHAR[]'],
    [1015, 'VARCHAR[]'],
    [1016, 'BIGINT[]'],
    [1021, 'REAL[]'],
    [1022, 'DOUBLE PRECISION[]'],
    [1042, 'CHAR'],
    [1043, 'VARCHAR'],
    [1082, 'DATE'],
    [1083, 'TIME'],
    [1114, 'TIMESTAMP'],
    [1115, 'TIMESTAMP[]'],
    [1182, 'DATE[]'],
    [1183, 'TIME[]'],
    [1184, 'TIMESTAMPTZ'],
    [1185, 'TIMESTAMPTZ[]'],
    [1186, 'INTERVAL'],
    [1187, 'INTERVAL[]'],
    [1231, 'NUMERIC[]'],
    [1700, 'NUMERIC'],
    [2950, 'UUID'],
    [2951, 'UUID[]'],
    [3802, 'JSONB'],
    [3807, 'JSONB[]'],
]);

const ARRAY_OID_TO_ELEMENT_OID = new Map([
    [199,  114],
    [1000, 16],
    [1001, 17],
    [1005, 21],
    [1007, 23],
    [1009, 25],
    [1014, 1042],
    [1015, 1043],
    [1016, 20],
    [1021, 700],
    [1022, 701],
    [1115, 1114],
    [1182, 1082],
    [1183, 1083],
    [1185, 1184],
    [1187, 1186],
    [1231, 1700],
    [2951, 2950],
    [3807, 3802],
]);

/**
 * Returns the element PostgreSQL type OID for a given array type OID, or `null` if not an array OID.
 * @param {number} arrayOid - PostgreSQL array type OID
 * @returns {number|null}
 */
export function getArrayElementOid(arrayOid) {
    return ARRAY_OID_TO_ELEMENT_OID.get(arrayOid) ?? null;
}

/**
 * Resolves a pgwire field descriptor from an internal SQL type name.
 * Returns `{ typeOid, typeLen, typeMod }` suitable for RowDescription messages.
 * Falls back to TEXT (OID 25) for unknown or missing types.
 * @param {string|undefined|null} internalType - Internal SQL type name (e.g. 'INTEGER', 'BOOLEAN')
 * @returns {{ typeOid: number, typeLen: number, typeMod: number }}
 */
export function resolveFieldDescriptor(internalType) {
    if (!internalType) return DEFAULT_DESCRIPTOR;
    return PG_TYPE_MAP.get(internalType.toUpperCase()) ?? DEFAULT_DESCRIPTOR;
}

/**
 * Maps a PostgreSQL type OID to the corresponding internal SQL type name.
 * Returns null for unspecified (OID 0), unknown (OID 705), or unrecognized OIDs
 * so the Binder can infer parameter types from query context.
 * @param {number|undefined|null} oid - PostgreSQL type OID from a Parse message
 * @returns {string|null} Internal SQL type name or null
 */
export function oidToInternalType(oid) {
    if (!oid || oid === 705) return null;
    return OID_TO_INTERNAL_TYPE.get(oid) ?? null;
}
