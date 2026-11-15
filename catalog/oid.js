/**
 * Deterministic 32-bit object identifier (OID) utilities for schemas and tables.
 *
 * PostgreSQL reserves OIDs below 16384 for built-in catalog objects (e.g.
 * pg_catalog = 11, public = 2200). User-defined schemas and all tables are
 * hashed into [16384, 2147483647] using FNV-1a so RowDescription and
 * pg_catalog queries observe stable, non-zero, collision-resistant OIDs.
 */

const FIRST_USER_OID = 16384;
const MAX_SIGNED_INT32 = 0x7fffffff;

/**
 * Computes a deterministic positive 31-bit integer in [16384, 2147483647].
 * @param {string} key - Unique identifier string to hash
 * @returns {number} Deterministic OID
 */
function fnv1aOid(key) {
    let hash = 0x811c9dc5;
    for (let i = 0; i < key.length; i++) {
        hash ^= key.charCodeAt(i);
        hash = Math.imul(hash, 0x01000193) >>> 0;
    }
    const span = MAX_SIGNED_INT32 - FIRST_USER_OID;
    return FIRST_USER_OID + (hash % span);
}

/**
 * Computes a deterministic OID for a database schema.
 * Uses standard PostgreSQL OIDs for built-in namespaces.
 * @param {string} schemaName - Schema name
 * @returns {number} Schema OID
 */
export function computeSchemaOid(schemaName) {
    if (schemaName === 'pg_catalog') return 11;
    if (schemaName === 'public') return 2200;
    if (schemaName === 'information_schema') return 13000;
    return fnv1aOid(`schema:${schemaName}`);
}

/**
 * Computes a deterministic OID for a table within a schema.
 * @param {string} schemaName - Schema name
 * @param {string} tableName - Table name
 * @returns {number} Table OID
 */
export function computeTableOid(schemaName, tableName) {
    return fnv1aOid(`table:${schemaName}.${tableName}`);
}
