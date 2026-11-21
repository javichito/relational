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
    [20,   'BIGINT'],
    [21,   'SMALLINT'],
    [23,   'INTEGER'],
    [25,   'TEXT'],
    [700,  'REAL'],
    [701,  'DOUBLE PRECISION'],
    [1042, 'CHAR'],
    [1043, 'VARCHAR'],
    [1082, 'DATE'],
    [1083, 'TIME'],
    [1114, 'TIMESTAMP'],
    [1184, 'TIMESTAMPTZ'],
    [1186, 'INTERVAL'],
    [1700, 'NUMERIC'],
]);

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
