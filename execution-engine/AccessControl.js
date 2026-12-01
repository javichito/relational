import ValidationError from './errors/ValidationError.js';

export const PUBLIC_GRANTEE = 'PUBLIC';

export const TABLE_PRIVILEGES = Object.freeze(['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES']);
export const SCHEMA_PRIVILEGES = Object.freeze(['USAGE', 'CREATE']);
export const DATABASE_PRIVILEGES = Object.freeze(['CREATE', 'CONNECT', 'TEMPORARY']);

/**
 * Returns the default ACL for the `public` schema (`USAGE` and `CREATE` granted to `PUBLIC`).
 * @returns {Map<string, Set<string>>}
 */
export function createDefaultPublicSchemaAcl() {
    return new Map([[PUBLIC_GRANTEE, new Set(['USAGE', 'CREATE'])]]);
}

/**
 * Returns the default ACL for built-in virtual system schemas (`USAGE` granted to `PUBLIC`).
 * @returns {Map<string, Set<string>>}
 */
export function createDefaultVirtualSchemaAcl() {
    return new Map([[PUBLIC_GRANTEE, new Set(['USAGE'])]]);
}

/**
 * Returns the default ACL for a database (`CONNECT` and `TEMPORARY` granted to `PUBLIC`).
 * @returns {Map<string, Set<string>>}
 */
export function createDefaultDatabaseAcl() {
    return new Map([[PUBLIC_GRANTEE, new Set(['CONNECT', 'TEMPORARY'])]]);
}

/**
 * Serializes a `Map<string, Set<string>>` ACL or grant-option map into a plain JSON-safe object.
 * @param {Map<string, Set<string>>|null|undefined} map - ACL map keyed by grantee role name
 * @returns {Object.<string, string[]>}
 */
export function serializeAclMap(map) {
    if (!map || !(map instanceof Map) || map.size === 0) {
        return {};
    }
    const result = {};
    for (const [grantee, privs] of map.entries()) {
        if (privs && privs.size > 0) {
            result[grantee] = [...privs].sort();
        }
    }
    return result;
}

/**
 * Deserializes a plain ACL object (or existing Map) into a `Map<string, Set<string>>`.
 * @param {Object|Map|null|undefined} obj - Serialized ACL object or map
 * @returns {Map<string, Set<string>>}
 */
export function deserializeAclMap(obj) {
    const map = new Map();
    if (!obj) {
        return map;
    }
    if (obj instanceof Map) {
        return cloneAclMap(obj);
    }
    if (typeof obj === 'object') {
        for (const [grantee, privs] of Object.entries(obj)) {
            if (Array.isArray(privs) && privs.length > 0) {
                map.set(grantee, new Set(privs.map(p => String(p).toUpperCase())));
            }
        }
    }
    return map;
}

/**
 * Deep-clones an ACL `Map<string, Set<string>>`.
 * @param {Map<string, Set<string>>|null|undefined} map - Source ACL map
 * @returns {Map<string, Set<string>>}
 */
export function cloneAclMap(map) {
    const copy = new Map();
    if (!map || !(map instanceof Map)) {
        return copy;
    }
    for (const [grantee, privs] of map.entries()) {
        if (privs && privs.size > 0) {
            copy.set(grantee, new Set(privs));
        }
    }
    return copy;
}

/**
 * Returns the canonical allowed privilege list for a catalog object type.
 * @param {'TABLE'|'VIEW'|'SCHEMA'|'DATABASE'} objectType - Catalog object category
 * @returns {readonly string[]}
 */
function getAllowedPrivilegesForType(objectType) {
    switch (objectType) {
        case 'TABLE':
        case 'VIEW':
            return TABLE_PRIVILEGES;
        case 'SCHEMA':
            return SCHEMA_PRIVILEGES;
        case 'DATABASE':
            return DATABASE_PRIVILEGES;
        default:
            throw new ValidationError(`Unsupported privilege target type "${objectType}"`, '0LP01');
    }
}

/**
 * Normalizes and validates raw SQL privilege names (expanding `ALL`/`ALL PRIVILEGES` and aliasing `TEMP` to `TEMPORARY`).
 * @param {'TABLE'|'VIEW'|'SCHEMA'|'DATABASE'} objectType - Target object category
 * @param {string[]} rawPrivileges - Parsed SQL privilege tokens
 * @returns {string[]} Deduplicated canonical privilege names
 */
export function normalizePrivileges(objectType, rawPrivileges) {
    const allowed = getAllowedPrivilegesForType(objectType);
    const allowedSet = new Set(allowed);
    const result = new Set();

    for (const raw of rawPrivileges) {
        const upper = String(raw).trim().toUpperCase();
        if (upper === 'ALL' || upper === 'ALL PRIVILEGES') {
            for (const p of allowed) {
                result.add(p);
            }
            continue;
        }
        const canonical = upper === 'TEMP' ? 'TEMPORARY' : upper;
        if (!allowedSet.has(canonical)) {
            throw new ValidationError(
                `invalid privilege type ${canonical} for ${objectType.toLowerCase()}`,
                '0LP01'
            );
        }
        result.add(canonical);
    }

    return [...result];
}

/**
 * Returns the session user identity (set at connection startup or via SET SESSION AUTHORIZATION).
 * @param {Object|null|undefined} session - Active session object
 * @returns {string}
 */
export function getSessionUser(session) {
    return session?.user || 'postgres';
}

/**
 * Returns the originally authenticated startup role before any `SET SESSION AUTHORIZATION`.
 * @param {Object|null|undefined} session - Active session object
 * @returns {string}
 */
export function getAuthenticatedUser(session) {
    return session?.authenticatedUser || session?.user || 'postgres';
}

/**
 * Returns the active effective role identity for permission checks (`CURRENT_USER`),
 * accounting for `SET ROLE` overrides.
 * @param {Object|null|undefined} session - Active session object
 * @returns {string}
 */
export function getCurrentUser(session) {
    return session?.currentRole || session?.user || 'postgres';
}

/**
 * Synchronizes `session.currentRole`, `session_authorization`, and `is_superuser` GUCs with current session state.
 * @param {Object|null|undefined} session - Active session object
 * @param {import('./GucRegistry.js').GucRegistry|null|undefined} gucs - Session GUC registry
 * @param {import('./DatabaseManager.js').DatabaseManager|null|undefined} databaseManager - Cluster database manager
 */
export function syncSessionRoleState(session, gucs, databaseManager) {
    if (gucs) {
        const roleVal = gucs.getOrNull ? gucs.getOrNull('role') : null;
        if (session) {
            session.currentRole = (roleVal && roleVal !== 'none') ? roleVal : null;
        }
        try {
            gucs.setInternal('session_authorization', getSessionUser(session));
        } catch {
            // Preserve session execution even if an internal test supplies a non-standard session user
        }
        const activeSuperuser = isSuperuser(databaseManager, getCurrentUser(session));
        try {
            gucs.setInternal('is_superuser', activeSuperuser ? 'on' : 'off');
        } catch {
            // Ignore GUC sync error if GUC definition is unavailable
        }
    }
}

/**
 * Returns whether `roleName` holds direct superuser status (superuser is never inherited via role membership).
 * @param {import('./DatabaseManager.js').DatabaseManager|null|undefined} databaseManager - Cluster database manager
 * @param {string} roleName - Role name to inspect
 * @returns {boolean}
 */
export function isSuperuser(databaseManager, roleName) {
    if (!databaseManager || !roleName) {
        return false;
    }
    return Boolean(databaseManager.getRole(roleName)?.isSuperuser);
}

/**
 * Returns whether `roleName` may create databases via superuser or direct `CREATEDB`.
 * @param {import('./DatabaseManager.js').DatabaseManager|null|undefined} databaseManager - Cluster database manager
 * @param {string} roleName - Role name to inspect
 * @returns {boolean}
 */
export function canCreateDb(databaseManager, roleName) {
    if (isSuperuser(databaseManager, roleName)) {
        return true;
    }
    return Boolean(databaseManager?.getRole(roleName)?.canCreateDb);
}

/**
 * Returns whether `roleName` may manage non-superuser roles via superuser or direct `CREATEROLE`.
 * @param {import('./DatabaseManager.js').DatabaseManager|null|undefined} databaseManager - Cluster database manager
 * @param {string} roleName - Role name to inspect
 * @returns {boolean}
 */
export function canCreateRole(databaseManager, roleName) {
    if (isSuperuser(databaseManager, roleName)) {
        return true;
    }
    return Boolean(databaseManager?.getRole(roleName)?.canCreateRole);
}

/**
 * Returns whether `roleName` is a direct or transitive member of `targetRole` (ignoring `INHERIT`).
 * Used for `SET ROLE` and `OWNER TO` checks where explicit role assumption is permitted even for `NOINHERIT` roles.
 * @param {import('./DatabaseManager.js').DatabaseManager|null|undefined} databaseManager - Cluster database manager
 * @param {string} roleName - Candidate member role
 * @param {string} targetRole - Target role name
 * @returns {boolean}
 */
export function isMemberOf(databaseManager, roleName, targetRole) {
    if (!roleName || !targetRole) {
        return false;
    }
    if (roleName === targetRole) {
        return true;
    }
    if (!databaseManager) {
        return false;
    }
    const visited = new Set([roleName]);
    const queue = [roleName];
    while (queue.length > 0) {
        const current = queue.shift();
        const role = databaseManager.getRole(current);
        if (!role || !role.memberOf) {
            continue;
        }
        for (const parent of role.memberOf) {
            if (parent === targetRole) {
                return true;
            }
            if (!visited.has(parent)) {
                visited.add(parent);
                queue.push(parent);
            }
        }
    }
    return false;
}

/**
 * Computes all role names whose privileges are implicitly active for `roleName`,
 * traversing `memberOf` edges only when the source role has `canInherit !== false`.
 * @param {import('./DatabaseManager.js').DatabaseManager|null|undefined} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 * @returns {Set<string>}
 */
export function getEffectiveRoles(databaseManager, roleName) {
    const effective = new Set();
    if (!roleName) {
        return effective;
    }
    effective.add(roleName);
    if (!databaseManager) {
        return effective;
    }

    const queue = [roleName];
    while (queue.length > 0) {
        const current = queue.shift();
        const role = databaseManager.getRole(current);
        if (!role || role.canInherit === false || !role.memberOf) {
            continue;
        }
        for (const parent of role.memberOf) {
            if (!effective.has(parent)) {
                effective.add(parent);
                queue.push(parent);
            }
        }
    }
    return effective;
}

/**
 * Returns whether `roleName` owns an object (via superuser, direct ownership, or inherited role ownership).
 * @param {import('./DatabaseManager.js').DatabaseManager|null|undefined} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 * @param {string|null|undefined} ownerName - Object owner role name
 * @returns {boolean}
 */
export function isObjectOwner(databaseManager, roleName, ownerName) {
    if (isSuperuser(databaseManager, roleName)) {
        return true;
    }
    return getEffectiveRoles(databaseManager, roleName).has(ownerName || 'postgres');
}

/**
 * Checks whether an ACL map grants `privilege` to `PUBLIC` or any effective inherited role of `roleName`.
 * @param {import('./DatabaseManager.js').DatabaseManager|null|undefined} databaseManager - Cluster database manager
 * @param {Map<string, Set<string>>|null|undefined} acl - Object ACL map
 * @param {string} roleName - Active role name
 * @param {string} privilege - Privilege name
 * @returns {boolean}
 */
export function hasAclPrivilege(databaseManager, acl, roleName, privilege) {
    if (!acl || !(acl instanceof Map)) {
        return false;
    }
    if (acl.get(PUBLIC_GRANTEE)?.has(privilege)) {
        return true;
    }
    const effective = getEffectiveRoles(databaseManager, roleName);
    for (const role of effective) {
        if (acl.get(role)?.has(privilege)) {
            return true;
        }
    }
    return false;
}

/**
 * Checks whether any effective role of `roleName` holds `WITH GRANT OPTION` for `privilege`.
 * @param {import('./DatabaseManager.js').DatabaseManager|null|undefined} databaseManager - Cluster database manager
 * @param {Map<string, Set<string>>|null|undefined} grantOptions - Grant option map
 * @param {string} roleName - Active role name
 * @param {string} privilege - Privilege name
 * @returns {boolean}
 */
export function hasGrantOption(databaseManager, grantOptions, roleName, privilege) {
    if (!grantOptions || !(grantOptions instanceof Map)) {
        return false;
    }
    const effective = getEffectiveRoles(databaseManager, roleName);
    for (const role of effective) {
        if (grantOptions.get(role)?.has(privilege)) {
            return true;
        }
    }
    return false;
}

/**
 * Checks whether `roleName` holds `privilege` on database `dbName`.
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} dbName - Database name
 * @param {string} roleName - Active role name
 * @param {string} privilege - Privilege name (`CONNECT`, `CREATE`, `TEMPORARY`)
 * @returns {boolean}
 */
export function hasDatabasePrivilege(databaseManager, dbName, roleName, privilege) {
    if (isSuperuser(databaseManager, roleName)) {
        return true;
    }
    const meta = databaseManager.getDatabaseMeta(dbName);
    if (isObjectOwner(databaseManager, roleName, meta.owner)) {
        return true;
    }
    return hasAclPrivilege(databaseManager, meta.acl, roleName, privilege);
}

/**
 * Checks whether `roleName` holds `privilege` on `schema`.
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {import('../catalog/SchemaDescriptor.js').SchemaDescriptor} schema - Target schema descriptor
 * @param {string} roleName - Active role name
 * @param {string} privilege - Privilege name (`USAGE`, `CREATE`)
 * @returns {boolean}
 */
export function hasSchemaPrivilege(databaseManager, schema, roleName, privilege) {
    if (!schema) {
        return false;
    }
    if (schema.isVirtual) {
        return privilege === 'USAGE';
    }
    if (isSuperuser(databaseManager, roleName)) {
        return true;
    }
    if (isObjectOwner(databaseManager, roleName, schema.owner)) {
        return true;
    }
    return hasAclPrivilege(databaseManager, schema.acl, roleName, privilege);
}

/**
 * Checks whether `roleName` holds `privilege` on a table or view descriptor.
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {import('../catalog/TableDescriptor.js').TableDescriptor|import('../catalog/ViewDescriptor.js').ViewDescriptor} relation - Table or view descriptor
 * @param {string} roleName - Active role name
 * @param {string} privilege - Privilege name (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `REFERENCES`)
 * @returns {boolean}
 */
export function hasRelationPrivilege(databaseManager, relation, roleName, privilege) {
    if (!relation) {
        return false;
    }
    if (relation.isVirtual) {
        return privilege === 'SELECT';
    }
    if (isSuperuser(databaseManager, roleName)) {
        return true;
    }
    if (isObjectOwner(databaseManager, roleName, relation.owner)) {
        return true;
    }
    return hasAclPrivilege(databaseManager, relation.acl, roleName, privilege);
}

/**
 * Checks whether `roleName` owns `relation` or holds any table/view privilege on it.
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {import('../catalog/TableDescriptor.js').TableDescriptor|import('../catalog/ViewDescriptor.js').ViewDescriptor} relation - Table or view descriptor
 * @param {string} roleName - Active role name
 * @returns {boolean}
 */
export function hasAnyRelationPrivilege(databaseManager, relation, roleName) {
    if (!relation) {
        return false;
    }
    if (relation.isVirtual) {
        return true;
    }
    if (isObjectOwner(databaseManager, roleName, relation.owner)) {
        return true;
    }
    return TABLE_PRIVILEGES.some(priv => hasAclPrivilege(databaseManager, relation.acl, roleName, priv));
}

/**
 * Requires `roleName` to be a superuser, throwing SQLSTATE `42501` otherwise.
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 * @param {string} message - Error message if unauthorized
 */
export function assertSuperuser(databaseManager, roleName, message) {
    if (!isSuperuser(databaseManager, roleName)) {
        throw new ValidationError(message, '42501');
    }
}

/**
 * Requires `roleName` to hold superuser or `CREATEDB` privilege (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 */
export function assertCanCreateDb(databaseManager, roleName) {
    if (!canCreateDb(databaseManager, roleName)) {
        throw new ValidationError('permission denied to create database', '42501');
    }
}

/**
 * Requires `roleName` to hold privileges to create a role with the given attributes (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 * @param {Object} [options={}] - Target role attribute flags
 */
export function assertCanCreateRole(databaseManager, roleName, options = {}) {
    if (!canCreateRole(databaseManager, roleName)) {
        throw new ValidationError('permission denied to create role', '42501');
    }
    if (!isSuperuser(databaseManager, roleName)) {
        if (options.isSuperuser || options.bypassRls || options.canReplication) {
            throw new ValidationError('must be superuser to create superusers or replication/bypassrls roles', '42501');
        }
    }
}

/**
 * Requires `roleName` to be authorized to alter `targetRoleName` with `options` (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 * @param {string} targetRoleName - Role being altered
 * @param {Object} targetRole - Existing target role descriptor
 * @param {Object} [options={}] - Requested attribute modifications
 */
export function assertCanAlterRole(databaseManager, roleName, targetRoleName, targetRole, options = {}) {
    if (isSuperuser(databaseManager, roleName)) {
        return;
    }
    const keys = Object.keys(options || {});
    if (roleName === targetRoleName && keys.length > 0 && keys.every(k => k === 'password')) {
        return;
    }
    if (!canCreateRole(databaseManager, roleName) || targetRole?.isSuperuser) {
        throw new ValidationError('permission denied to alter role', '42501');
    }
    if (
        options.isSuperuser !== undefined ||
        options.bypassRls !== undefined ||
        options.canReplication !== undefined
    ) {
        throw new ValidationError('must be superuser to alter superuser, replication, or bypassrls attributes', '42501');
    }
}

/**
 * Requires `roleName` to be authorized to drop `targetRoleName` (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 * @param {string} targetRoleName - Role being dropped
 * @param {Object|null} targetRole - Existing target role descriptor (null if missing with IF EXISTS)
 */
export function assertCanDropRole(databaseManager, roleName, targetRoleName, targetRole) {
    if (isSuperuser(databaseManager, roleName)) {
        return;
    }
    if (!canCreateRole(databaseManager, roleName) || targetRole?.isSuperuser) {
        throw new ValidationError(`permission denied to drop role "${targetRoleName}"`, '42501');
    }
}

/**
 * Requires `roleName` to be authorized to grant or revoke membership in all `targetRoleNames` (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 * @param {string[]} targetRoleNames - Roles being granted or revoked
 */
export function assertCanGrantOrRevokeRole(databaseManager, roleName, targetRoleNames) {
    if (isSuperuser(databaseManager, roleName)) {
        return;
    }
    if (!canCreateRole(databaseManager, roleName)) {
        throw new ValidationError('permission denied to grant or revoke role membership', '42501');
    }
    for (const targetName of targetRoleNames) {
        const target = databaseManager?.getRole(targetName);
        if (target?.isSuperuser) {
            throw new ValidationError(`must be superuser to grant or revoke superuser role "${targetName}"`, '42501');
        }
    }
}

/**
 * Requires `roleName` to hold `privilege` on database `dbName` (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} dbName - Database name
 * @param {string} roleName - Active role name
 * @param {string} privilege - Required database privilege
 */
export function assertDatabasePrivilege(databaseManager, dbName, roleName, privilege) {
    if (!hasDatabasePrivilege(databaseManager, dbName, roleName, privilege)) {
        throw new ValidationError(`permission denied for database "${dbName}"`, '42501');
    }
}

/**
 * Requires `roleName` to hold `privilege` on `schema` (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {import('../catalog/SchemaDescriptor.js').SchemaDescriptor} schema - Schema descriptor
 * @param {string} roleName - Active role name
 * @param {string} privilege - Required schema privilege
 */
export function assertSchemaPrivilege(databaseManager, schema, roleName, privilege) {
    if (!hasSchemaPrivilege(databaseManager, schema, roleName, privilege)) {
        throw new ValidationError(`permission denied for schema ${schema?.name ?? ''}`, '42501');
    }
}

/**
 * Requires `roleName` to hold `privilege` on `relation` (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {import('../catalog/TableDescriptor.js').TableDescriptor|import('../catalog/ViewDescriptor.js').ViewDescriptor} relation - Table or view descriptor
 * @param {string} roleName - Active role name
 * @param {string} privilege - Required relation privilege
 */
export function assertRelationPrivilege(databaseManager, relation, roleName, privilege) {
    if (!hasRelationPrivilege(databaseManager, relation, roleName, privilege)) {
        const label = relation?.isView ? 'view' : 'table';
        throw new ValidationError(`permission denied for ${label} ${relation?.name ?? ''}`, '42501');
    }
}

/**
 * Requires `roleName` to own `relation` or hold at least one privilege on it (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {import('../catalog/TableDescriptor.js').TableDescriptor|import('../catalog/ViewDescriptor.js').ViewDescriptor} relation - Table or view descriptor
 * @param {string} roleName - Active role name
 */
export function assertAnyRelationPrivilege(databaseManager, relation, roleName) {
    if (!hasAnyRelationPrivilege(databaseManager, relation, roleName)) {
        const label = relation?.isView ? 'view' : 'table';
        throw new ValidationError(`permission denied for ${label} ${relation?.name ?? ''}`, '42501');
    }
}

/**
 * Requires `roleName` to be owner (directly, via inheritance, or as superuser) of the object (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 * @param {string|null|undefined} ownerName - Object owner role name
 * @param {string} objectKind - Human-readable object type (`table`, `view`, `schema`, `database`)
 * @param {string} objectName - Object name for diagnostics
 */
export function assertObjectOwner(databaseManager, roleName, ownerName, objectKind, objectName) {
    if (!isObjectOwner(databaseManager, roleName, ownerName)) {
        throw new ValidationError(`must be owner of ${objectKind} ${objectName}`, '42501');
    }
}

/**
 * Requires `roleName` to be superuser, object owner, or holder of `GRANT OPTION` for every privilege (`42501` otherwise).
 * @param {import('./DatabaseManager.js').DatabaseManager} databaseManager - Cluster database manager
 * @param {string} roleName - Active role name
 * @param {string|null|undefined} ownerName - Object owner role name
 * @param {Map<string, Set<string>>|null|undefined} grantOptions - Grant option map for the object
 * @param {string[]} privileges - Normalized privileges being granted or revoked
 * @param {string} objectKind - Object type name
 * @param {string} objectName - Object name for diagnostics
 */
export function assertCanGrantOrRevokeOnObject(
    databaseManager, roleName, ownerName, grantOptions, privileges, objectKind, objectName
) {
    if (isObjectOwner(databaseManager, roleName, ownerName)) {
        return;
    }
    const allWithGrant = privileges.every(p => hasGrantOption(databaseManager, grantOptions, roleName, p));
    if (!allWithGrant) {
        throw new ValidationError(`permission denied for ${objectKind} ${objectName}`, '42501');
    }
}
