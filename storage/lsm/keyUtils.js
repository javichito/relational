/**
 * Helpers for schema-qualified LSM row keys and index/table identifiers.
 */

const DEFAULT_SCHEMA = 'public';

/**
 * Resolve a potentially schema-qualified name into schema, bare name, and qualified name.
 * @param {string} name - Bare name or 'schema.name'
 * @param {string} [defaultSchema='public'] - Schema to use when name is unqualified
 * @returns {{ schemaName: string, name: string, qualifiedName: string }}
 */
export function resolveSchemaAndName(name, defaultSchema = DEFAULT_SCHEMA) {
    if (typeof name === 'string' && name.includes('.')) {
        const dotIdx = name.indexOf('.');
        const schemaName = name.slice(0, dotIdx);
        const bareName = name.slice(dotIdx + 1);
        return {
            schemaName,
            name: bareName,
            qualifiedName: `${schemaName}.${bareName}`
        };
    }

    const schemaName = defaultSchema ?? DEFAULT_SCHEMA;
    return {
        schemaName,
        name,
        qualifiedName: `${schemaName}.${name}`
    };
}

/**
 * Build a schema-qualified primary LSM row key: `row:{schemaName}.{tableName}:{encodedPk}`.
 * @param {string} tableName - Table name (bare or schema-qualified)
 * @param {string} encodedPk - Encoded primary key
 * @param {string} [schemaName='public'] - Schema name when tableName is unqualified
 * @returns {string}
 */
export function buildRowKey(tableName, encodedPk, schemaName = DEFAULT_SCHEMA) {
    const { qualifiedName } = resolveSchemaAndName(tableName, schemaName);
    return `row:${qualifiedName}:${encodedPk}`;
}

/**
 * Build inclusive-start / exclusive-end scan bounds for all rows of a table.
 * @param {string} tableName - Table name (bare or schema-qualified)
 * @param {string} [schemaName='public'] - Schema name when tableName is unqualified
 * @returns {{ startKey: string, endKey: string }}
 */
export function buildRowScanRange(tableName, schemaName = DEFAULT_SCHEMA) {
    const { qualifiedName } = resolveSchemaAndName(tableName, schemaName);
    return {
        startKey: `row:${qualifiedName}:`,
        endKey: `row:${qualifiedName}:~`
    };
}

/**
 * Parse a primary LSM row key (either legacy `row:{table}:{pk}` or `row:{schema}.{table}:{pk}`).
 * @param {string} key - Primary LSM key
 * @returns {{ schemaName: string|null, tableName: string, encodedPk: string }|null}
 */
export function parseRowKey(key) {
    if (typeof key !== 'string' || !key.startsWith('row:')) {
        return null;
    }

    const firstColon = 3; // index of ':' in 'row:'
    const secondColon = key.indexOf(':', firstColon + 1);
    if (secondColon === -1) {
        return null;
    }

    const namePart = key.slice(firstColon + 1, secondColon);
    const encodedPk = key.slice(secondColon + 1);

    if (namePart.includes('.')) {
        const dotIdx = namePart.indexOf('.');
        return {
            schemaName: namePart.slice(0, dotIdx),
            tableName: namePart.slice(dotIdx + 1),
            encodedPk
        };
    }

    return {
        schemaName: null,
        tableName: namePart,
        encodedPk
    };
}

/**
 * Detect whether a key uses the legacy un-namespaced format `row:{name}:{pk}` (no dot in name segment).
 * @param {string} key - Primary LSM key
 * @returns {boolean}
 */
export function isLegacyRowKey(key) {
    const parsed = parseRowKey(key);
    return parsed !== null && parsed.schemaName === null;
}
