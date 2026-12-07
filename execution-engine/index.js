import { evaluateExpressionAsync } from './evaluateExpression.js';
import getExpressionDataType from './getExpressionDataType.js';
import { isParameterDescriptor } from './ParameterUtils.js';
import { GucRegistry, parseLogMinDurationMs } from './GucRegistry.js';
import { getLogger, getDefaultMinDurationStatementMs, logSlowQuery } from '../utils/Logger.js';
import { getMetricsRegistry, classifyAstCommand } from '../utils/MetricsRegistry.js';
import { getSessionRegistry } from './SessionRegistry.js';
import ValidationError from './errors/ValidationError.js';
import DivisionByZeroError from './errors/DivisionByZeroError.js';
import {
    toStorageRow, fromStorageRow, toOutputValue, encodeCompositePrimaryKey,
    validateAndCastValue
} from './ValueUtils.js';
import {
    CopyStreamParser,
    coerceCopyFieldValue,
    formatCopyHeader,
    formatCopyRow,
    normalizeCopyOptions
} from './CopyFormat.js';
import {
    reservoirSample, computeColumnStats, compareValues,
    MAX_SAMPLE_SIZE, DEFAULT_NUM_BUCKETS
} from '../catalog/Statistics.js';

import { SystemTables } from '../catalog/SystemTables.js';
import {
    ColumnDescriptor,
    IndexDescriptor,
    SchemaDescriptor,
    TableDescriptor,
    ViewDescriptor
} from '../catalog/index.js';
import {
    buildSequenceRecord,
    alterSequenceRecord,
    serializeSequenceEdit,
    buildEnumTypeRecord
} from '../catalog/Catalog.js';
import * as TypeSystem from '../query-processor/binder/TypeSystem.js';
import { deserializeDefaultExpr, formatDefaultExpr } from '../catalog/ColumnDescriptor.js';
import { renameColumnInExpr, renameTableInExpr } from '../catalog/ExprAstUtils.js';
import { containsVolatileFunction } from '../query-processor/optimizer/PredicatePushdown.js';
import {
    bumpCatalogOverlayVersion,
    checkOverlayUniqueConstraints,
    cloneCatalogOverlay,
    cloneSchemaDescriptor,
    cloneTableDescriptor,
    createEmptyCatalogOverlay,
    createOverlayFilteredLsm,
    createTransactionalCatalogView,
    findOverlayUniqueViolation,
    getCachedTransactionalCatalogView,
    getHiddenCommittedTables,
    getSupersededIndexNames,
    hasCatalogOverlay,
    validatePrimaryKeyColumnsAndRows,
    validateUniqueIndexColumnsAndRows
} from './TransactionCatalogOverlay.js';
import { buildRowKey, buildRowScanRange } from '../storage/lsm/keyUtils.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../storage/lsm/mvccUtils.js';
import { AsyncLocalStorage } from 'node:async_hooks';
import path from 'path';
import { fileURLToPath } from 'url';
import { defaultRealEnv } from '../utils/env/index.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { BindingContext } from '../query-processor/binder/BindingContext.js';
import parseSql from '../parser/index.js';
import { DatabaseManager, DEFAULT_DATABASE } from './DatabaseManager.js';
import { parseLockTimeoutMs } from './LockManager.js';
import {
    checkCancellation,
    checkCancellationAndYield,
    createStatementTimeoutError,
    createUserCancelError
} from './QueryCancellation.js';
import {
    SpillFileWriter,
    readSpillRecords,
    createSpillDir,
    createSpillBudget
} from '../query-processor/physical-plan/SpillUtils.js';
import { createEmptyWriteSummary } from './SsiManager.js';
import { ForeignKeyManager, validateAndResolveForeignKeys } from './ForeignKeyManager.js';
import {
    applyAlterTableActionsToOverlay,
    findColumnDependencies,
    findConstraintByName,
    findDependentFksForUniqueOrPk,
    migrateTablePrimaryKey
} from './AlterTableManager.js';
import { resolveSelectColumnName } from './PlanExecutor.js';
import { evaluateColumnDefault, validateColumnDefaults } from './DefaultUtils.js';
import { validateCheckConstraints, enforceCheckConstraints } from './CheckConstraintUtils.js';
import {
    PUBLIC_GRANTEE,
    normalizePrivileges,
    cloneAclMap,
    getSessionUser,
    getAuthenticatedUser,
    getCurrentUser,
    syncSessionRoleState,
    isSuperuser,
    isMemberOf,
    isObjectOwner,
    hasSchemaPrivilege,
    hasRelationPrivilege,
    hasAnyRelationPrivilege,
    assertSuperuser,
    assertCanCreateDb,
    assertCanCreateRole,
    assertCanAlterRole,
    assertCanDropRole,
    assertCanGrantOrRevokeRole,
    assertDatabasePrivilege,
    assertSchemaPrivilege,
    assertRelationPrivilege,
    assertAnyRelationPrivilege,
    assertObjectOwner,
    assertCanGrantOrRevokeOnObject
} from './AccessControl.js';

export { ValidationError, DivisionByZeroError };

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const absoluteDataPath = process.env.DATA_DIR || path.join(__dirname, '..', 'data');

const databaseManagerContext = new AsyncLocalStorage();
const _defaultDatabaseManager = new DatabaseManager(absoluteDataPath);
await _defaultDatabaseManager.open();

/**
 * Runs an async/sync callback scoped to a specific `DatabaseManager` instance
 * so multi-node servers in the same process remain strictly isolated.
 * @param {DatabaseManager} dbMgr - Scoped DatabaseManager instance
 * @param {Function} fn - Callback to execute
 * @returns {*}
 */
export function runWithDatabaseManager(dbMgr, fn) {
    if (!dbMgr) {
        return fn();
    }
    return databaseManagerContext.run(dbMgr, fn);
}

/**
 * Return the active cluster DatabaseManager instance for the current async context.
 * @returns {DatabaseManager}
 */
export function getDatabaseManager() {
    return databaseManagerContext.getStore() || _defaultDatabaseManager;
}

/**
 * Return the runtime environment (`RealEnv` or `SimEnv`) associated with the active DatabaseManager.
 * @returns {import('../utils/env/RealEnv.js').RealEnv|import('../utils/env/SimEnv.js').SimEnv}
 */
function getActiveEnv() {
    return getDatabaseManager()?.env || defaultRealEnv;
}

const databaseManager = new Proxy({}, {
    get(_target, prop) {
        const active = getDatabaseManager();
        const val = active[prop];
        return typeof val === 'function' ? val.bind(active) : val;
    },
    set(_target, prop, value) {
        const active = getDatabaseManager();
        active[prop] = value;
        return true;
    }
});

/**
 * Read-only catalog view for PgWire introspection (avoids exposing mutable Catalog methods).
 * @param {string} [databaseName=DEFAULT_DATABASE] - Target database name
 * @returns {Object} Read-only catalog introspection interface
 */
export function getCatalogReader(databaseName = DEFAULT_DATABASE, explicitDbManager = null) {
    const activeMgr = explicitDbManager || getDatabaseManager();
    const db = activeMgr.getDatabase(databaseName) || activeMgr.getDatabase(DEFAULT_DATABASE);
    const catalog = db.catalog;
    return {
        getSchema: (name) => catalog.getSchema(name),
        getSchemasList: () => catalog.getSchemasList(),
        listSchemas: (includeVirtual = false) => catalog.listSchemas(includeVirtual),
        listTables: (schemaName) => catalog.listTables(schemaName),
        resolveTable: (schemaName, tableName) => catalog.resolveTable(schemaName, tableName),
        resolveTableBySearchPath: (tableName, searchPath) => catalog.resolveTableBySearchPath(tableName, searchPath),
        getIndexesForTable: (tableName, schemaName) => catalog.getIndexesForTable(tableName, schemaName),
        getRowCount: (key) => catalog.getRowCount(key),
        hasDatabase: (name) => databaseManager.hasDatabase(name),
        listDatabases: () => databaseManager.listDatabases(),
        getDatabaseMeta: (name) => databaseManager.getDatabaseMeta(name),
        listRoles: () => databaseManager.listRoles(),
        getRole: (name) => databaseManager.getRole(name)
    };
}

/**
 * Resolve a table by explicit schema name or by searching the session's searchPath.
 * @param {import('../catalog/Catalog.js').Catalog} catalog - Target database catalog
 * @param {string|null|undefined} schemaName - Explicit schema name from AST
 * @param {string} tableName - Table name
 * @param {string[]} searchPath - Session search path
 * @returns {{ schema: string, table: import('../catalog/TableDescriptor.js').TableDescriptor }|null}
 */
function resolveTableWithSchema(catalog, schemaName, tableName, searchPath, activeRole = null) {
    if (schemaName) {
        if (activeRole) {
            const schema = catalog.getSchema(schemaName);
            if (schema && !hasSchemaPrivilege(databaseManager, schema, activeRole, 'USAGE')) {
                throw new ValidationError(`permission denied for schema ${schemaName}`, '42501');
            }
        }
        const table = catalog.resolveTable(schemaName, tableName);
        return table ? { schema: schemaName, table } : null;
    }
    if (activeRole) {
        let firstDeniedSchema = null;
        for (const s of searchPath) {
            const schema = catalog.getSchema(s);
            if (!schema) continue;
            const table = catalog.resolveTable(s, tableName);
            if (!table) continue;
            if (!hasSchemaPrivilege(databaseManager, schema, activeRole, 'USAGE')) {
                if (!firstDeniedSchema) {
                    firstDeniedSchema = s;
                }
                continue;
            }
            return { schema: s, table };
        }
        if (firstDeniedSchema) {
            throw new ValidationError(`permission denied for schema ${firstDeniedSchema}`, '42501');
        }
        return null;
    }
    return catalog.resolveTableBySearchPath(tableName, searchPath);
}

/**
 * Resolve a relation (table or view) by explicit schema or searchPath with optional `USAGE` checks.
 * @param {import('../catalog/Catalog.js').Catalog} catalog
 * @param {string|null|undefined} schemaName
 * @param {string} relationName
 * @param {string[]} searchPath
 * @param {string|null} [activeRole=null]
 * @returns {{ kind: 'TABLE'|'VIEW', schema: string, descriptor: Object }|null}
 */
function resolveRelationWithSchema(catalog, schemaName, relationName, searchPath, activeRole = null) {
    if (schemaName) {
        if (activeRole) {
            const schema = catalog.getSchema(schemaName);
            if (schema && !hasSchemaPrivilege(databaseManager, schema, activeRole, 'USAGE')) {
                throw new ValidationError(`permission denied for schema ${schemaName}`, '42501');
            }
        }
        const table = catalog.resolveTable(schemaName, relationName);
        if (table) return { kind: 'TABLE', schema: schemaName, descriptor: table };
        const view = catalog.resolveView(schemaName, relationName);
        if (view) return { kind: 'VIEW', schema: schemaName, descriptor: view };
        return null;
    }
    let firstDeniedSchema = null;
    for (const s of searchPath) {
        const schema = catalog.getSchema(s);
        if (!schema) continue;
        const table = catalog.resolveTable(s, relationName);
        const view = !table ? catalog.resolveView(s, relationName) : null;
        if (!table && !view) continue;
        if (activeRole && !hasSchemaPrivilege(databaseManager, schema, activeRole, 'USAGE')) {
            if (!firstDeniedSchema) {
                firstDeniedSchema = s;
            }
            continue;
        }
        return table
            ? { kind: 'TABLE', schema: s, descriptor: table }
            : { kind: 'VIEW', schema: s, descriptor: view };
    }
    if (firstDeniedSchema) {
        throw new ValidationError(`permission denied for schema ${firstDeniedSchema}`, '42501');
    }
    return null;
}

/**
 * Applies a GRANT or REVOKE privilege update to an existing ACL and grant-option map.
 * @param {{ action: 'GRANT'|'REVOKE', privileges: string[], grantees: string[], withGrantOption?: boolean, grantOptionFor?: boolean, currentAcl: Map, currentGrantOpt: Map }} params
 * @returns {{ nextAcl: Map<string, Set<string>>, nextGrantOpt: Map<string, Set<string>> }}
 */
function computeUpdatedAclMaps({
    action, privileges, grantees, withGrantOption = false, grantOptionFor = false, currentAcl, currentGrantOpt
}) {
    const nextAcl = cloneAclMap(currentAcl);
    const nextGrantOpt = cloneAclMap(currentGrantOpt);

    if (action === 'GRANT') {
        for (const grantee of grantees) {
            let aclSet = nextAcl.get(grantee);
            if (!aclSet) {
                aclSet = new Set();
                nextAcl.set(grantee, aclSet);
            }
            for (const priv of privileges) {
                aclSet.add(priv);
            }
            if (withGrantOption) {
                let goSet = nextGrantOpt.get(grantee);
                if (!goSet) {
                    goSet = new Set();
                    nextGrantOpt.set(grantee, goSet);
                }
                for (const priv of privileges) {
                    goSet.add(priv);
                }
            }
        }
    } else {
        for (const grantee of grantees) {
            const goSet = nextGrantOpt.get(grantee);
            if (goSet) {
                for (const priv of privileges) {
                    goSet.delete(priv);
                }
                if (goSet.size === 0) {
                    nextGrantOpt.delete(grantee);
                }
            }
            if (!grantOptionFor) {
                const aclSet = nextAcl.get(grantee);
                if (aclSet) {
                    for (const priv of privileges) {
                        aclSet.delete(priv);
                    }
                    if (aclSet.size === 0) {
                        nextAcl.delete(grantee);
                    }
                }
            }
        }
    }

    return { nextAcl, nextGrantOpt };
}

/**
 * Format a tabular introspection result into the wire-protocol JSON response string.
 * @param {{ rows: Array<Array>, columnNames: string[], columnTypes: string[] }} result - Tabular result
 * @returns {string}
 */
function formatShowResult(result) {
    const rowsStr = result.rows.map(row =>
        '[' + row.map(v => v === null ? 'null' : JSON.stringify(v)).join(', ') + ']'
    ).join(', ');
    const colNamesStr = result.columnNames.map(n => `"${n}"`).join(', ');
    const colTypesStr = result.columnTypes.map(t => `"${t}"`).join(', ');
    return `{"status":"ok","rows":[${rowsStr}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;
}

/**
 * Guard against mutating reserved system schemas (rel_*).
 * @param {string} schemaName - Schema name to check
 */
function assertWritableSchema(schemaName) {
    if (schemaName && (schemaName.startsWith('rel_') || schemaName === 'pg_catalog' || schemaName === 'information_schema')) {
        throw new ValidationError(`Cannot modify system schema ${schemaName}`, '42501');
    }
}

/**
 * Releases all runtime resources held by a transaction descriptor (MVCC snapshot,
 * pessimistic row locks, and — when aborted — SSI tracking state). Idempotent.
 * @param {Object|null|undefined} tx - Active or ending transaction descriptor
 */
export function releaseTransactionSnapshot(tx) {
    if (!tx) {
        return;
    }
    if (tx.snapshot && tx.txManager) {
        tx.txManager.releaseSnapshot(tx.snapshot);
        tx.snapshot = null;
    }
    if (tx.lockManager) {
        tx.lockManager.releaseAll(tx.txId);
    }
    if (!tx.committed && tx.ssiRegistered && tx.ssiManager) {
        tx.ssiManager.abortTransaction(tx.txId);
        tx.ssiRegistered = false;
    }
}

/**
 * Transitions an active transaction into aborted (`failed = true`) state.
 * Preserves the MVCC snapshot, locks, and SSI tracking when savepoints exist so a subsequent
 * `ROLLBACK TO SAVEPOINT` can recover cleanly; otherwise releases them immediately so waiters unblock.
 * @param {Object|null|undefined} tx - Active transaction descriptor
 */
export function markTransactionAborted(tx) {
    if (!tx) {
        return;
    }
    if (!tx.savepoints || tx.savepoints.length === 0) {
        releaseTransactionSnapshot(tx);
    }
    tx.failed = true;
}

/**
 * Deep-clones a transaction's write overlay Map so savepoint snapshots are isolated
 * from subsequent writes and repeatable rollbacks to the same savepoint.
 * @param {Map<string, Object>} overlay - Active writeOverlay Map
 * @returns {Map<string, Object>}
 */
function cloneWriteOverlay(overlay) {
    const copy = new Map();
    if (!overlay) return copy;
    for (const [k, entry] of overlay.entries()) {
        copy.set(k, {
            ...entry,
            row: Array.isArray(entry.row) ? [...entry.row] : entry.row,
            baseRow: Array.isArray(entry.baseRow) ? [...entry.baseRow] : entry.baseRow
        });
    }
    return copy;
}

/**
 * Clones a transaction's `viewOverlay` Map so savepoint snapshots remain isolated
 * from subsequent view DDL mutations and repeatable rollbacks.
 * @param {Map<string, Object>|null|undefined} overlay - Active viewOverlay Map
 * @returns {Map<string, Object>}
 */
function cloneViewOverlay(overlay) {
    const copy = new Map();
    if (!overlay) return copy;
    for (const [k, entry] of overlay.entries()) {
        copy.set(k, { ...entry });
    }
    return copy;
}

/**
 * Resolves a view in `schemaName`, checking uncommitted transaction `viewOverlay` before `catalog`.
 * @param {import('../catalog/Catalog.js').Catalog} catalog
 * @param {Map<string, Object>|null|undefined} viewOverlay
 * @param {string} schemaName
 * @param {string} viewName
 * @returns {import('../catalog/ViewDescriptor.js').ViewDescriptor|null}
 */
function resolveEffectiveView(catalog, viewOverlay, schemaName, viewName) {
    if (viewOverlay) {
        const key = `${schemaName}.${viewName}`;
        if (viewOverlay.has(key)) {
            const entry = viewOverlay.get(key);
            return entry.op === 'create' ? entry.view : null;
        }
    }
    return catalog.resolveView(schemaName, viewName);
}

/**
 * Resolves a view along `searchPath`, checking uncommitted transaction `viewOverlay` before `catalog`.
 * @param {import('../catalog/Catalog.js').Catalog} catalog
 * @param {Map<string, Object>|null|undefined} viewOverlay
 * @param {string} viewName
 * @param {string[]} searchPath
 * @returns {{ schema: string, view: import('../catalog/ViewDescriptor.js').ViewDescriptor }|null}
 */
function resolveEffectiveViewBySearchPath(catalog, viewOverlay, viewName, searchPath) {
    for (const schemaName of searchPath) {
        const view = resolveEffectiveView(catalog, viewOverlay, schemaName, viewName);
        if (view) {
            return { schema: schemaName, view };
        }
    }
    return null;
}

/**
 * Restores a transaction's write overlay, view overlay, locks, and GUCs to the most recent savepoint
 * named `name`, preserving that savepoint on the stack and clearing `tx.failed`.
 * @param {Object} session - Active client session
 * @param {GucRegistry} gucs - Session GUC registry
 * @param {string} name - Savepoint name
 */
function rollbackToSavepoint(session, gucs, name) {
    const tx = session.transaction;
    const savepoints = tx.savepoints || [];
    let idx = -1;
    for (let i = savepoints.length - 1; i >= 0; i--) {
        if (savepoints[i].name === name) {
            idx = i;
            break;
        }
    }
    if (idx === -1) {
        throw new ValidationError(`savepoint "${name}" does not exist`, '3B001');
    }
    const sp = savepoints[idx];
    // Per SQL standard, ROLLBACK TO SAVEPOINT keeps the target savepoint active and discards newer ones
    tx.savepoints.length = idx + 1;
    tx.writeOverlay = cloneWriteOverlay(sp.writeOverlay);
    tx.viewOverlay = cloneViewOverlay(sp.viewOverlay);
    tx.catalogOverlay = cloneCatalogOverlay(sp.catalogOverlay);
    if (tx.catalogOverlay) {
        bumpCatalogOverlayVersion(tx.catalogOverlay);
    }
    tx.viewOverlayVersion = (tx.viewOverlayVersion ?? 0) + 1;
    tx._cachedCatalogView = null;
    tx.localGucs = new Map(sp.localGucs);
    tx.localSessionUser = sp.localSessionUser;
    tx.deferredConstraints = new Map(sp.deferredConstraints || []);
    tx.deferredAll = sp.deferredAll ?? null;
    tx.pendingNotifications = (sp.pendingNotifications || []).map(n => ({ ...n }));
    tx.pendingListenOps = (sp.pendingListenOps || []).map(op => ({ ...op }));
    if (sp.sessionUser !== undefined && session) {
        session.user = sp.sessionUser;
    }
    if (sp.gucSnapshot && gucs) {
        gucs.restore(sp.gucSnapshot);
        session.searchPath = gucs.getSearchPathArray();
        syncSessionRoleState(session, gucs, databaseManager);
    } else if (session) {
        syncSessionRoleState(session, gucs, databaseManager);
    }
    if (tx.lockManager) {
        tx.lockManager.restoreHeldLocks(tx.txId, sp.heldLocks);
    }
    tx.failed = false;
}

/**
 * Lazily initialize and return the transaction-local catalog DDL overlay.
 * @param {Object} tx - Active transaction object
 * @returns {Object} Mutable catalog overlay
 */
function ensureCatalogOverlay(tx) {
    if (!tx.catalogOverlay) {
        tx.catalogOverlay = createEmptyCatalogOverlay();
    }
    return tx.catalogOverlay;
}

/**
 * Appends MVCC tombstones for superseded committed disk keys of rewritten/renamed tables
 * and atomic sync batches for committed secondary indexes modified in a DDL transaction.
 * @param {Object} params
 */
async function appendRewrittenStorageAndIndexSyncBatches({
    lsmBatches,
    statDeltas,
    dmlCommitTs,
    baseReadTs,
    postDdlCatalog,
    catalogOverlay,
    overlay,
    lsm,
    effectiveCommitLsm,
    indexManager,
    droppedCommittedTables
}) {
    const renameMap = new Map();
    for (const op of catalogOverlay?.ops || []) {
        if (op.type === 'ALTER_RENAME_TABLE') {
            renameMap.set(`${op.schemaName}.${op.oldName}`, `${op.schemaName}.${op.newName}`);
        }
    }
    const resolveFinalTableKey = (qKey) => {
        let cur = qKey;
        const visited = new Set();
        while (renameMap.has(cur) && !visited.has(cur)) {
            visited.add(cur);
            cur = renameMap.get(cur);
        }
        return cur;
    };

    const rewrittenTables = catalogOverlay?.rewrittenCommittedTables || new Set();
    const rewrittenFinalTableKeys = new Set();
    const extraPrimaryDeletes = [];

    for (const origQKey of rewrittenTables) {
        if (droppedCommittedTables.has(origQKey)) {
            continue;
        }
        const finalQKey = resolveFinalTableKey(origQKey);
        rewrittenFinalTableKeys.add(finalQKey);
        const dotIdx = origQKey.indexOf('.');
        const sName = origQKey.slice(0, dotIdx);
        const tName = origQKey.slice(dotIdx + 1);
        const { startKey, endKey } = buildRowScanRange(tName, sName);
        let oldDiskCount = 0;
        // eslint-disable-next-line no-await-in-loop
        for await (const entry of lsm.scanVersioned(startKey, endKey, baseReadTs)) {
            oldDiskCount += 1;
            const ovEntry = overlay.get(entry.key);
            if (!ovEntry || ovEntry.type !== 'put') {
                extraPrimaryDeletes.push({
                    type: 'put',
                    key: encodeVersionedKey(entry.key, dmlCommitTs),
                    value: MVCC_TOMBSTONE
                });
            }
        }
        if (oldDiskCount > 0) {
            statDeltas.set(finalQKey, (statDeltas.get(finalQKey) ?? 0) - oldDiskCount);
        }
    }

    if (extraPrimaryDeletes.length > 0) {
        const existingPrimary = lsmBatches.get('primary') || [];
        lsmBatches.set('primary', [...extraPrimaryDeletes, ...existingPrimary]);
    }

    const tablesWithOverlayWrites = new Set(rewrittenFinalTableKeys);
    for (const entry of overlay.values()) {
        tablesWithOverlayWrites.add(`${entry.schemaName}.${entry.tableName}`);
    }

    if (catalogOverlay?.indexes && catalogOverlay.indexes.size > 0) {
        for (const entry of catalogOverlay.indexes.values()) {
            if (entry.op !== 'alter' || !entry.descriptor) continue;
            const idxSchema = entry.schemaName ?? entry.descriptor.schema ?? 'public';
            const liveIdx = indexManager.getIndex(entry.indexName, idxSchema);
            if (!liveIdx) continue;
            const targetTableKey = `${idxSchema}.${entry.descriptor.tableName}`;
            const needsSync = Boolean(entry.needsRebuild) || tablesWithOverlayWrites.has(targetTableKey);
            if (!needsSync) continue;

            const newTable = postDdlCatalog.resolveTable(idxSchema, entry.descriptor.tableName);
            if (!newTable) continue;

            let liveRows = [];
            if (rewrittenFinalTableKeys.has(targetTableKey) || droppedCommittedTables.has(targetTableKey)) {
                for (const ovEntry of overlay.values()) {
                    if (
                        ovEntry.type === 'put' &&
                        ovEntry.schemaName === idxSchema &&
                        ovEntry.tableName === newTable.name
                    ) {
                        liveRows.push({ encodedPk: ovEntry.encodedPk, row: ovEntry.row });
                    }
                }
            } else {
                // eslint-disable-next-line no-await-in-loop
                liveRows = await collectVisibleTableRows({
                    lsm: effectiveCommitLsm,
                    schemaName: idxSchema,
                    tableName: newTable.name,
                    readTs: baseReadTs,
                    overlay
                });
            }

            const newIdxKeySet = new Set();
            const newIdxPuts = [];
            const origDef = liveIdx.indexDef;
            try {
                liveIdx.indexDef = {
                    ...origDef,
                    tableName: newTable.name,
                    columns: [...entry.descriptor.columns],
                    includeColumns: [...(entry.descriptor.includeColumns || [])],
                    ...(entry.descriptor.columnOptions ? { columnOptions: entry.descriptor.columnOptions.map(o => ({ ...o })) } : {}),
                    ...(entry.descriptor.encodingVersion ? { encodingVersion: entry.descriptor.encodingVersion } : {})
                };
                for (const item of liveRows) {
                    const logicalKey = liveIdx.buildIndexKey(item.row, item.encodedPk, newTable);
                    newIdxKeySet.add(logicalKey);
                    newIdxPuts.push(liveIdx.buildInsertEntry(item.row, item.encodedPk, newTable, dmlCommitTs));
                }
            } finally {
                liveIdx.indexDef = origDef;
            }

            const idxDeletes = [];
            const idxStart = `idx:${entry.indexName}|`;
            const idxEnd = `idx:${entry.indexName}}`;
            // eslint-disable-next-line no-await-in-loop
            for await (const oldEntry of liveIdx.lsm.scanVersioned(idxStart, idxEnd, baseReadTs)) {
                if (!newIdxKeySet.has(oldEntry.key)) {
                    idxDeletes.push({
                        type: 'put',
                        key: encodeVersionedKey(oldEntry.key, dmlCommitTs),
                        value: MVCC_TOMBSTONE
                    });
                }
            }

            const merged = [...idxDeletes, ...newIdxPuts];
            if (merged.length > 0) {
                lsmBatches.set(`idx:${idxSchema}.${entry.indexName}`, merged);
            }
        }
    }
}

/**
 * Resolve effective catalog, table map view, and LSM proxy for the current session.
 * Uncommitted schema, table, index, and view changes stay isolated inside `session.transaction`.
 * @param {Object} db - Active database instance
 * @param {Object|null} session - Client session state
 * @returns {{ effectiveCatalog: Object, effectiveTables: Object, effectiveLsm: Object }}
 */
function getEffectiveExecutionContext(db, session) {
    const { catalog, tables, lsm } = db;
    const tx = session?.transaction;
    if (tx && (hasCatalogOverlay(tx) || (tx.viewOverlay && tx.viewOverlay.size > 0))) {
        const cached = getCachedTransactionalCatalogView(catalog, tx);
        const effectiveCatalog = cached.view;
        const effectiveTables = cached.tablesView;
        const hiddenTables = getHiddenCommittedTables(tx.catalogOverlay);
        const effectiveLsm = hiddenTables.size > 0
            ? createOverlayFilteredLsm(lsm, hiddenTables)
            : lsm;
        return { effectiveCatalog, effectiveTables, effectiveLsm };
    }
    return { effectiveCatalog: catalog, effectiveTables: tables, effectiveLsm: lsm };
}

/**
 * Collects the UnifiedWal LSM names (`primary` plus any secondary indexes on the target tables)
 * so callers can wait for LSM write capacity outside `commitMutex`.
 * @param {import('../catalog/Catalog.js').Catalog} catalog
 * @param {Array<{ schemaName: string, tableName: string }>} tableRefs
 * @returns {Array<string>}
 */
function collectTargetLsmNames(catalog, tableRefs) {
    const names = new Set(['primary']);
    if (!catalog || !Array.isArray(tableRefs)) {
        return [...names];
    }
    for (const ref of tableRefs) {
        if (!ref?.tableName) continue;
        const schemaName = ref.schemaName ?? 'public';
        const indexes = catalog.getIndexesForTable?.(ref.tableName, schemaName) || [];
        for (const idx of indexes) {
            names.add(`idx:${idx.schema ?? schemaName}.${idx.name}`);
        }
    }
    return [...names];
}

/**
 * Remove all staged row writes/deletes belonging to a dropped table from `tx.writeOverlay`.
 * @param {Map<string, Object>|null|undefined} writeOverlay - Transaction write overlay
 * @param {string} schemaName - Schema name
 * @param {string} tableName - Table name
 */
function purgeWriteOverlayForTable(writeOverlay, schemaName, tableName) {
    if (!writeOverlay || writeOverlay.size === 0) return;
    for (const [key, entry] of writeOverlay.entries()) {
        if (entry.schemaName === schemaName && entry.tableName === tableName) {
            writeOverlay.delete(key);
        }
    }
}

/**
 * Build a `TableDescriptor` instance matching committed `Catalog.createTable` defaults
 * for transaction-local DDL simulation before `COMMIT`.
 * @param {Object} params
 * @returns {TableDescriptor}
 */
function buildOverlayTableDescriptor({
    schemaName,
    tableName,
    columns,
    primaryKeyColumns = null,
    primaryKeyConstraintName = null,
    foreignKeys = [],
    checkConstraints = [],
    owner = 'postgres'
}) {
    const colDescriptors = columns.map(c => new ColumnDescriptor(
        c.isSerial
            ? { ...c, notNull: true, sequenceName: c.sequenceName || `${schemaName}.${tableName}_${c.name}_seq` }
            : (typeof c.toJSON === 'function' ? c.toJSON() : c)
    ));
    const pkCols = Array.isArray(primaryKeyColumns) && primaryKeyColumns.length > 0
        ? [...primaryKeyColumns]
        : colDescriptors.filter(c => c.primaryKey).map(c => c.name);
    const primaryKey = pkCols.length === 1 ? pkCols[0] : null;
    return new TableDescriptor(tableName, colDescriptors, primaryKey, schemaName, null, false, {
        primaryKeyColumns: pkCols,
        primaryKeyConstraintName: primaryKeyConstraintName ?? null,
        foreignKeys: foreignKeys || [],
        checkConstraints: checkConstraints || [],
        owner: owner || 'postgres'
    });
}

/**
 * Replay and validate all uncommitted DDL operations sequentially against the latest committed
 * catalog state under `commitMutex` before any durable WAL or MANIFEST writes occur.
 * Returns the projected post-DDL catalog view so subsequent DML/FK/view checks validate against it.
 * @param {Object} params
 * @returns {Promise<{ postDdlCatalog: Object, simOverlay: Object }>}
 */
async function validateCatalogOpsForCommit({
    catalog,
    catalogOverlay,
    viewOverlay,
    writeOverlay,
    lsm,
    searchPath,
    readTs = Infinity
}) {
    const simOverlay = createEmptyCatalogOverlay();
    const resolvedOpFks = new Map();
    if (!catalogOverlay || !Array.isArray(catalogOverlay.ops) || catalogOverlay.ops.length === 0) {
        return {
            postDdlCatalog: createTransactionalCatalogView(catalog, catalogOverlay, viewOverlay),
            simOverlay,
            resolvedOpFks
        };
    }

    for (let opIdx = 0; opIdx < catalogOverlay.ops.length; opIdx++) {
        const op = catalogOverlay.ops[opIdx];
        const simCatalog = createTransactionalCatalogView(catalog, simOverlay, null);

        if (op.type === 'CREATE_SCHEMA') {
            if (simCatalog.getSchema(op.schemaName)) {
                if (!op.ifNotExists) {
                    throw new ValidationError(`Schema ${op.schemaName} already exists`, '42P06');
                }
                continue;
            }
            simOverlay.schemas.set(op.schemaName, {
                op: 'create',
                schemaName: op.schemaName,
                descriptor: new SchemaDescriptor(op.schemaName, new Map(), null, false, new Map(), { owner: op.owner })
            });
        } else if (op.type === 'ALTER_SCHEMA_OWNER') {
            const sc = simCatalog.getSchema(op.schemaName);
            if (!sc) {
                throw new ValidationError(`Schema ${op.schemaName} doesn't exist`, '3F000');
            }
            const clonedSchema = cloneSchemaDescriptor(sc);
            clonedSchema.owner = op.owner;
            const prev = simOverlay.schemas.get(op.schemaName);
            simOverlay.schemas.set(op.schemaName, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                descriptor: clonedSchema
            });
        } else if (op.type === 'DROP_SCHEMA') {
            const sc = simCatalog.getSchema(op.schemaName);
            if (!sc) {
                if (!op.ifExists) {
                    throw new ValidationError(`Schema ${op.schemaName} doesn't exist`, '3F000');
                }
                continue;
            }
            if ((sc.tables.size > 0 || sc.views.size > 0) && !op.cascade) {
                throw new ValidationError(`Schema ${op.schemaName} is not empty and cascade is false`, '2BP01');
            }
            for (const tbl of sc.tables.values()) {
                const qKey = `${op.schemaName}.${tbl.name}`;
                if (catalog.resolveTable(op.schemaName, tbl.name)) {
                    simOverlay.droppedCommittedTables.add(qKey);
                }
                simOverlay.tables.set(qKey, { op: 'drop', schemaName: op.schemaName, tableName: tbl.name, descriptor: null });
                for (const idx of simCatalog.getIndexesForTable(tbl.name, op.schemaName)) {
                    const iKey = `${op.schemaName}.${idx.name}`;
                    if (catalog.resolveIndex(op.schemaName, idx.name)) {
                        simOverlay.indexes.set(iKey, { op: 'drop', schemaName: op.schemaName, indexName: idx.name, descriptor: null });
                    } else {
                        simOverlay.indexes.delete(iKey);
                    }
                }
            }
            simOverlay.schemas.set(op.schemaName, { op: 'drop', schemaName: op.schemaName, descriptor: null });
        } else if (op.type === 'CREATE_TABLE') {
            const schemaDesc = simCatalog.getSchema(op.schemaName);
            if (!schemaDesc) {
                throw new ValidationError(`Schema ${op.schemaName} doesn't exist`, '3F000');
            }
            if (simCatalog.resolveTable(op.schemaName, op.tableName) || simCatalog.resolveView(op.schemaName, op.tableName)) {
                throw new ValidationError(`Table ${op.tableName} already exists`, '42P07');
            }
            for (const uq of op.uniqueConstraints || []) {
                if (simCatalog.hasIndex(uq.name, op.schemaName)) {
                    throw new ValidationError(`Relation "${uq.name}" already exists in schema ${op.schemaName}`, '42P07');
                }
            }
            const columns = op.columns.map(c => ColumnDescriptor.fromJSON(c));
            const resolvedFks = validateAndResolveForeignKeys({
                catalog: simCatalog,
                targetSchema: op.schemaName,
                tableName: op.tableName,
                columns,
                primaryKeyColumns: op.primaryKeyColumns ?? null,
                uniqueConstraints: op.uniqueConstraints || [],
                foreignKeys: op.rawForeignKeys || op.foreignKeys || [],
                searchPath: op.searchPath || searchPath
            });
            resolvedOpFks.set(opIdx, resolvedFks);
            const tblDesc = buildOverlayTableDescriptor({
                schemaName: op.schemaName,
                tableName: op.tableName,
                columns,
                primaryKeyColumns: op.primaryKeyColumns ?? null,
                primaryKeyConstraintName: op.primaryKeyConstraintName ?? null,
                foreignKeys: resolvedFks,
                checkConstraints: op.checkConstraints || [],
                owner: op.owner
            });
            simOverlay.tables.set(`${op.schemaName}.${op.tableName}`, {
                op: 'create',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: tblDesc,
                createdInTx: true
            });
            for (const uq of op.uniqueConstraints || []) {
                simOverlay.indexes.set(`${op.schemaName}.${uq.name}`, {
                    op: 'create',
                    schemaName: op.schemaName,
                    indexName: uq.name,
                    descriptor: new IndexDescriptor({
                        name: uq.name,
                        tableName: op.tableName,
                        schema: op.schemaName,
                        columns: uq.columns,
                        includeColumns: [],
                        unique: true,
                        encodingVersion: 2,
                        isUncommitted: true
                    })
                });
            }
        } else if (op.type === 'ALTER_TABLE_OWNER') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const cloned = cloneTableDescriptor(tbl);
            cloned.owner = op.owner;
            const prev = simOverlay.tables.get(`${op.schemaName}.${op.tableName}`);
            simOverlay.tables.set(`${op.schemaName}.${op.tableName}`, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx: Boolean(prev?.createdInTx)
            });
        } else if (op.type === 'ALTER_TABLE_ADD_PK') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const createdInTx = Boolean(prev?.createdInTx);
            const hiddenSet = new Set([
                ...simOverlay.droppedCommittedTables,
                ...(catalogOverlay.rewrittenCommittedTables || [])
            ]);
            const effectiveSimLsm = createOverlayFilteredLsm(lsm, hiddenSet);
            // eslint-disable-next-line no-await-in-loop
            const visibleRows = await collectVisibleTableRows({
                lsm: effectiveSimLsm,
                schemaName: op.schemaName,
                tableName: op.tableName,
                readTs,
                overlay: createdInTx ? null : writeOverlay
            });
            validatePrimaryKeyColumnsAndRows({
                table: tbl,
                pkColumns: op.columns,
                constraintName: op.constraintName,
                rows: visibleRows
            });
            const pkColSet = new Set(op.columns);
            const updatedCols = tbl.columns.map(c => new ColumnDescriptor({
                ...c.toJSON(),
                primaryKey: pkColSet.has(c.name) ? true : c.primaryKey,
                notNull: pkColSet.has(c.name) ? true : c.notNull
            }));
            const cloned = new TableDescriptor(
                tbl.name,
                updatedCols,
                op.columns.length === 1 ? op.columns[0] : null,
                op.schemaName,
                tbl.oid,
                false,
                {
                    primaryKeyColumns: [...op.columns],
                    primaryKeyConstraintName: op.constraintName || `${tbl.name}_pkey`,
                    foreignKeys: tbl.foreignKeys || [],
                    checkConstraints: tbl.checkConstraints || [],
                    owner: tbl.owner,
                    acl: tbl.acl,
                    grantOptions: tbl.grantOptions
                }
            );
            cloned.hasUncommittedPk = !createdInTx && !op.skipPkMigration;
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx
            });
        } else if (op.type === 'ALTER_TABLE_ADD_FK') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const fkName = op.constraint.name;
            const duplicateName =
                (tbl.foreignKeys || []).some(fk => fk.name === fkName) ||
                tbl.primaryKeyConstraintName === fkName ||
                (tbl.checkConstraints || []).some(cc => cc.name === fkName);
            if (duplicateName) {
                throw new ValidationError(`constraint "${fkName}" for relation "${tbl.name}" already exists`, '42710');
            }
            const [resolvedFk] = validateAndResolveForeignKeys({
                catalog: simCatalog,
                targetSchema: op.schemaName,
                tableName: tbl.name,
                columns: tbl.columns,
                primaryKeyColumns: tbl.getPrimaryKeyColumns(),
                uniqueConstraints: simCatalog.getIndexesForTable(tbl.name, op.schemaName).filter(i => i.unique).map(i => ({ columns: i.columns })),
                foreignKeys: [op.constraint],
                searchPath: op.searchPath || searchPath
            });
            resolvedOpFks.set(opIdx, resolvedFk);
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const createdInTx = Boolean(prev?.createdInTx);
            const cloned = cloneTableDescriptor(tbl);
            cloned.foreignKeys = [...(cloned.foreignKeys || []), resolvedFk];
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx
            });
            // Re-validate committed disk rows against the newly added FK
            if (!createdInTx && !simOverlay.droppedCommittedTables.has(qKey) && !(catalogOverlay.rewrittenCommittedTables?.has(qKey))) {
                const effectiveSimLsm = createOverlayFilteredLsm(lsm, simOverlay.droppedCommittedTables);
                const tempCatalog = createTransactionalCatalogView(catalog, simOverlay, null);
                // eslint-disable-next-line no-await-in-loop
                const committedRows = await collectVisibleTableRows({
                    lsm: effectiveSimLsm,
                    schemaName: op.schemaName,
                    tableName: tbl.name,
                    readTs,
                    overlay: writeOverlay
                });
                for (const item of committedRows) {
                    // eslint-disable-next-line no-await-in-loop
                    await ForeignKeyManager.validateChildRow({
                        childTable: cloned,
                        childSchema: op.schemaName,
                        childRow: item.row,
                        catalog: tempCatalog,
                        lsm: effectiveSimLsm,
                        indexManager: null,
                        readTs,
                        overlay: writeOverlay,
                        constraintFilter: new Set([String(resolvedFk.name || '').toLowerCase()])
                    });
                }
            }
        } else if (op.type === 'ALTER_ADD_COLUMN') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const cloned = cloneTableDescriptor(tbl);
            if (!cloned.columns.some(c => c.name === op.column.name)) {
                cloned.columns.push(ColumnDescriptor.fromJSON(op.column));
            }
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx: Boolean(prev?.createdInTx)
            });
        } else if (op.type === 'ALTER_DROP_COLUMN') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const cloned = cloneTableDescriptor(tbl);
            cloned.columns = cloned.columns.filter(c => c.name !== op.columnName);
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx: Boolean(prev?.createdInTx)
            });
        } else if (op.type === 'ALTER_COLUMN_TYPE') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const cloned = cloneTableDescriptor(tbl);
            const cIdx = cloned.columns.findIndex(c => c.name === op.columnName);
            if (cIdx !== -1) {
                cloned.columns[cIdx] = ColumnDescriptor.fromJSON(op.column);
            }
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx: Boolean(prev?.createdInTx)
            });
        } else if (op.type === 'ALTER_COLUMN_DEFAULT') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const cloned = cloneTableDescriptor(tbl);
            const cIdx = cloned.columns.findIndex(c => c.name === op.columnName);
            if (cIdx !== -1) {
                const prevJson = cloned.columns[cIdx].toJSON();
                delete prevJson.hasDefault;
                delete prevJson.defaultExpr;
                delete prevJson.default;
                if (!op.hasDefault) {
                    delete prevJson.isSerial;
                    delete prevJson.sequenceName;
                }
                cloned.columns[cIdx] = new ColumnDescriptor({
                    ...prevJson,
                    ...(op.hasDefault ? { hasDefault: true, defaultExpr: op.defaultExpr } : {})
                });
            }
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx: Boolean(prev?.createdInTx)
            });
        } else if (op.type === 'ALTER_COLUMN_NOT_NULL') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const cloned = cloneTableDescriptor(tbl);
            const cIdx = cloned.columns.findIndex(c => c.name === op.columnName);
            if (cIdx !== -1) {
                cloned.columns[cIdx] = new ColumnDescriptor({
                    ...cloned.columns[cIdx].toJSON(),
                    notNull: Boolean(op.notNull)
                });
            }
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx: Boolean(prev?.createdInTx)
            });
        } else if (op.type === 'ALTER_RENAME_COLUMN') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const cloned = cloneTableDescriptor(tbl);
            cloned.columns = cloned.columns.map(c => (
                c.name === op.oldColumnName ? new ColumnDescriptor({ ...c.toJSON(), name: op.newColumnName }) : c
            ));
            if (cloned.primaryKey === op.oldColumnName) cloned.primaryKey = op.newColumnName;
            cloned.primaryKeyColumns = (cloned.primaryKeyColumns || []).map(c => (c === op.oldColumnName ? op.newColumnName : c));
            cloned.foreignKeys = (cloned.foreignKeys || []).map(fk => ({
                ...fk,
                columns: fk.columns.map(c => (c === op.oldColumnName ? op.newColumnName : c)),
                refColumns: ((fk.refSchema ?? op.schemaName) === op.schemaName && fk.refTable === tbl.name)
                    ? fk.refColumns.map(c => (c === op.oldColumnName ? op.newColumnName : c))
                    : [...fk.refColumns]
            }));
            cloned.checkConstraints = (cloned.checkConstraints || []).map(cc => ({
                name: cc.name,
                expression: renameColumnInExpr(cc.expression, op.oldColumnName, op.newColumnName)
            }));
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx: Boolean(prev?.createdInTx)
            });
            for (const [otherSchemaName, schemaDesc] of simCatalog.schemas.entries()) {
                if (schemaDesc.isVirtual) continue;
                for (const otherTable of schemaDesc.tables.values()) {
                    if (otherSchemaName === op.schemaName && otherTable.name === op.tableName) continue;
                    let changed = false;
                    const nextFks = (otherTable.foreignKeys || []).map(fk => {
                        if ((fk.refSchema ?? otherSchemaName) === op.schemaName && fk.refTable === op.tableName && fk.refColumns.includes(op.oldColumnName)) {
                            changed = true;
                            return { ...fk, refColumns: fk.refColumns.map(c => (c === op.oldColumnName ? op.newColumnName : c)) };
                        }
                        return fk;
                    });
                    if (changed) {
                        const oKey = `${otherSchemaName}.${otherTable.name}`;
                        const oPrev = simOverlay.tables.get(oKey);
                        const oClone = cloneTableDescriptor(otherTable);
                        oClone.foreignKeys = nextFks;
                        simOverlay.tables.set(oKey, {
                            op: oPrev?.op === 'create' ? 'create' : 'alter',
                            schemaName: otherSchemaName,
                            tableName: otherTable.name,
                            descriptor: oClone,
                            createdInTx: Boolean(oPrev?.createdInTx)
                        });
                    }
                }
            }
            for (const idx of simCatalog.getIndexesForTable(op.tableName, op.schemaName)) {
                const idxSchema = idx.schema ?? op.schemaName;
                const iKey = `${idxSchema}.${idx.name}`;
                const prevIdx = simOverlay.indexes.get(iKey);
                const nextDesc = new IndexDescriptor({
                    ...idx.toJSON(),
                    columns: idx.columns.map(c => (c === op.oldColumnName ? op.newColumnName : c)),
                    includeColumns: (idx.includeColumns || []).map(c => (c === op.oldColumnName ? op.newColumnName : c)),
                    isUncommitted: true
                });
                simOverlay.indexes.set(iKey, {
                    op: prevIdx?.op === 'create' ? 'create' : 'alter',
                    schemaName: idxSchema,
                    indexName: idx.name,
                    descriptor: nextDesc
                });
            }
        } else if (op.type === 'ALTER_RENAME_TABLE') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.oldName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.oldName} doesn't exist`, '42P01');
            }
            if (op.oldName !== op.newName && (simCatalog.resolveTable(op.schemaName, op.newName) || simCatalog.resolveView(op.schemaName, op.newName))) {
                throw new ValidationError(`relation "${op.newName}" already exists`, '42P07');
            }
            const oldKey = `${op.schemaName}.${op.oldName}`;
            const newKey = `${op.schemaName}.${op.newName}`;
            const prev = simOverlay.tables.get(oldKey);
            const renamed = cloneTableDescriptor(tbl);
            renamed.name = op.newName;
            renamed.foreignKeys = (renamed.foreignKeys || []).map(fk => ({
                ...fk,
                refTable: ((fk.refSchema ?? op.schemaName) === op.schemaName && fk.refTable === op.oldName) ? op.newName : fk.refTable
            }));
            renamed.checkConstraints = (renamed.checkConstraints || []).map(cc => ({
                name: cc.name,
                expression: renameTableInExpr(cc.expression, op.oldName, op.newName)
            }));
            if (catalog.resolveTable(op.schemaName, op.oldName)) {
                simOverlay.tables.set(oldKey, { op: 'drop', schemaName: op.schemaName, tableName: op.oldName, descriptor: null, createdInTx: false });
            } else {
                simOverlay.tables.delete(oldKey);
            }
            simOverlay.tables.set(newKey, {
                op: prev?.createdInTx ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.newName,
                descriptor: renamed,
                createdInTx: Boolean(prev?.createdInTx)
            });
            for (const idx of simCatalog.getIndexesForTable(op.oldName, op.schemaName)) {
                const idxSchema = idx.schema ?? op.schemaName;
                const iKey = `${idxSchema}.${idx.name}`;
                const prevIdx = simOverlay.indexes.get(iKey);
                simOverlay.indexes.set(iKey, {
                    op: prevIdx?.op === 'create' ? 'create' : 'alter',
                    schemaName: idxSchema,
                    indexName: idx.name,
                    descriptor: new IndexDescriptor({ ...idx.toJSON(), tableName: op.newName, isUncommitted: true })
                });
            }
            for (const [otherSchemaName, schemaDesc] of simCatalog.schemas.entries()) {
                if (schemaDesc.isVirtual) continue;
                for (const otherTable of schemaDesc.tables.values()) {
                    if (otherSchemaName === op.schemaName && otherTable.name === op.oldName) continue;
                    let changed = false;
                    const nextFks = (otherTable.foreignKeys || []).map(fk => {
                        if ((fk.refSchema ?? otherSchemaName) === op.schemaName && fk.refTable === op.oldName) {
                            changed = true;
                            return { ...fk, refTable: op.newName };
                        }
                        return fk;
                    });
                    if (changed) {
                        const oKey = `${otherSchemaName}.${otherTable.name}`;
                        const oPrev = simOverlay.tables.get(oKey);
                        const oClone = cloneTableDescriptor(otherTable);
                        oClone.foreignKeys = nextFks;
                        simOverlay.tables.set(oKey, {
                            op: oPrev?.op === 'create' ? 'create' : 'alter',
                            schemaName: otherSchemaName,
                            tableName: otherTable.name,
                            descriptor: oClone,
                            createdInTx: Boolean(oPrev?.createdInTx)
                        });
                    }
                }
            }
        } else if (op.type === 'ALTER_ADD_CONSTRAINT') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const cloned = cloneTableDescriptor(tbl);
            if (op.constraintType === 'CHECK') {
                cloned.checkConstraints = [
                    ...(cloned.checkConstraints || []),
                    { name: op.constraint.name, expression: deserializeDefaultExpr(op.constraint.expression) }
                ];
            }
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx: Boolean(prev?.createdInTx)
            });
        } else if (op.type === 'ALTER_DROP_CONSTRAINT') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            const prev = simOverlay.tables.get(qKey);
            const cloned = cloneTableDescriptor(tbl);
            if (op.constraintType === 'CHECK') {
                cloned.checkConstraints = (cloned.checkConstraints || []).filter(cc => cc.name !== op.constraintName);
            } else if (op.constraintType === 'FOREIGN_KEY') {
                cloned.foreignKeys = (cloned.foreignKeys || []).filter(fk => fk.name !== op.constraintName);
            } else if (op.constraintType === 'PRIMARY_KEY') {
                cloned.primaryKey = null;
                cloned.primaryKeyColumns = [];
                cloned.primaryKeyConstraintName = null;
                cloned.hasUncommittedPk = false;
                cloned.columns = cloned.columns.map(col => (
                    col.primaryKey ? new ColumnDescriptor({ ...col.toJSON(), primaryKey: false }) : col
                ));
            }
            simOverlay.tables.set(qKey, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: op.schemaName,
                tableName: op.tableName,
                descriptor: cloned,
                createdInTx: Boolean(prev?.createdInTx)
            });
        } else if (op.type === 'DROP_TABLE') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                if (!op.ifExists) {
                    throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
                }
                continue;
            }
            const dependents = ForeignKeyManager.findReferencingForeignKeys(
                simCatalog, op.schemaName, op.tableName, { excludeSelf: true }
            );
            if (dependents.length > 0) {
                if (!op.cascade) {
                    const depNames = [...new Set(dependents.map(d => d.childTable.name))].join(', ');
                    throw new ValidationError(
                        `cannot drop table ${op.tableName} because other objects depend on it (foreign key constraint on ${depNames})`,
                        '2BP01'
                    );
                }
                for (const dep of dependents) {
                    const cKey = `${dep.childSchema}.${dep.childTable.name}`;
                    const cPrev = simOverlay.tables.get(cKey);
                    const cCloned = cloneTableDescriptor(dep.childTable);
                    cCloned.foreignKeys = (cCloned.foreignKeys || []).filter(
                        fk => !((fk.refSchema ?? dep.childSchema) === op.schemaName && fk.refTable === op.tableName)
                    );
                    simOverlay.tables.set(cKey, {
                        op: cPrev?.op === 'create' ? 'create' : 'alter',
                        schemaName: dep.childSchema,
                        tableName: dep.childTable.name,
                        descriptor: cCloned,
                        createdInTx: Boolean(cPrev?.createdInTx)
                    });
                }
            }
            const qKey = `${op.schemaName}.${op.tableName}`;
            for (const idx of simCatalog.getIndexesForTable(op.tableName, op.schemaName)) {
                const iKey = `${op.schemaName}.${idx.name}`;
                if (catalog.resolveIndex(op.schemaName, idx.name)) {
                    simOverlay.indexes.set(iKey, { op: 'drop', schemaName: op.schemaName, indexName: idx.name, descriptor: null });
                } else {
                    simOverlay.indexes.delete(iKey);
                }
            }
            if (catalog.resolveTable(op.schemaName, op.tableName)) {
                simOverlay.droppedCommittedTables.add(qKey);
            }
            simOverlay.tables.set(qKey, { op: 'drop', schemaName: op.schemaName, tableName: op.tableName, descriptor: null, createdInTx: false });
        } else if (op.type === 'CREATE_INDEX') {
            const tbl = simCatalog.resolveTable(op.schemaName, op.tableName);
            if (!tbl) {
                throw new ValidationError(`Table ${op.schemaName}.${op.tableName} doesn't exist`, '42P01');
            }
            if (simCatalog.hasIndex(op.indexName, op.schemaName)) {
                throw new ValidationError(`Index ${op.indexName} already exists in schema ${op.schemaName}`, '42P07');
            }
            const hiddenSet = new Set([
                ...simOverlay.droppedCommittedTables,
                ...(catalogOverlay.rewrittenCommittedTables || [])
            ]);
            const effectiveSimLsm = createOverlayFilteredLsm(lsm, hiddenSet);
            const tableCreatedInTx = Boolean(simOverlay.tables.get(`${op.schemaName}.${op.tableName}`)?.createdInTx);
            // eslint-disable-next-line no-await-in-loop
            const visibleRows = await collectVisibleTableRows({
                lsm: effectiveSimLsm,
                schemaName: op.schemaName,
                tableName: op.tableName,
                readTs,
                overlay: tableCreatedInTx ? null : writeOverlay
            });
            validateUniqueIndexColumnsAndRows({
                indexDef: op.indexDef,
                table: tbl,
                rows: visibleRows
            });
            simOverlay.indexes.set(`${op.schemaName}.${op.indexName}`, {
                op: 'create',
                schemaName: op.schemaName,
                indexName: op.indexName,
                descriptor: new IndexDescriptor({ ...op.indexDef, isUncommitted: true })
            });
        } else if (op.type === 'DROP_INDEX') {
            const existingIdx = simCatalog.resolveIndex(op.schemaName, op.indexName);
            if (!existingIdx) {
                if (!op.ifExists) {
                    throw new ValidationError(`Index ${op.schemaName}.${op.indexName} doesn't exist`, '42704');
                }
                continue;
            }
            const iKey = `${op.schemaName}.${op.indexName}`;
            const prevIdx = simOverlay.indexes.get(iKey);
            if (prevIdx?.op === 'create' && !catalog.resolveIndex(op.schemaName, op.indexName)) {
                simOverlay.indexes.delete(iKey);
            } else {
                simOverlay.indexes.set(iKey, { op: 'drop', schemaName: op.schemaName, indexName: op.indexName, descriptor: null });
            }
        }
    }

    return {
        postDdlCatalog: createTransactionalCatalogView(catalog, catalogOverlay, viewOverlay),
        simOverlay,
        resolvedOpFks
    };
}

/**
 * Builds the SSI write summary (written row keys, tables, and changed secondary index keys)
 * from a transaction's write overlay for `SERIALIZABLE` commit validation.
 * @param {Map<string, Object>|null} overlay - Transaction write overlay
 * @param {Map<string, Object>} resolvedTables - Cache of resolved TableDescriptors
 * @param {import('../catalog/Catalog.js').Catalog} catalog
 * @param {import('../storage/lsm/IndexManager.js').IndexManager} indexManager
 * @returns {{ writtenKeys: Set<string>, writtenTables: Set<string>, insertedTables: Set<string>, writtenIndexKeys: Map<string, Set<string>> }}
 */
function buildSsiWriteSummary(overlay, resolvedTables, catalog, indexManager) {
    const summary = createEmptyWriteSummary();
    if (!overlay || overlay.size === 0) {
        return summary;
    }

    const addIdxKey = (indexFullName, idxKey) => {
        let keySet = summary.writtenIndexKeys.get(indexFullName);
        if (!keySet) {
            keySet = new Set();
            summary.writtenIndexKeys.set(indexFullName, keySet);
        }
        keySet.add(idxKey);
    };

    for (const [key, entry] of overlay.entries()) {
        const qualifiedTable = `${entry.schemaName}.${entry.tableName}`;
        summary.writtenKeys.add(key);
        summary.writtenTables.add(qualifiedTable);
        addIdxKey(`pk:${qualifiedTable}`, key);
        if (entry.isNew) {
            summary.insertedTables.add(qualifiedTable);
        }

        const table = resolvedTables.get(qualifiedTable) || catalog.resolveTable(entry.schemaName, entry.tableName);
        if (!table) {
            continue;
        }
        const indexes = catalog.getIndexesForTable(entry.tableName, entry.schemaName) || [];
        for (const idxDesc of indexes) {
            const idxSchema = idxDesc.schema ?? entry.schemaName;
            const secIdx = indexManager.getIndex(idxDesc.name, idxSchema);
            if (!secIdx) {
                continue;
            }
            const idxFullName = `idx:${idxSchema}.${idxDesc.name}`;

            if (entry.type === 'put') {
                if (entry.isNew) {
                    addIdxKey(idxFullName, secIdx.buildIndexKey(entry.row, entry.encodedPk, table));
                } else {
                    const oldIdxKey = secIdx.buildIndexKey(entry.baseRow, entry.encodedPk, table);
                    const newIdxKey = secIdx.buildIndexKey(entry.row, entry.encodedPk, table);
                    if (oldIdxKey !== newIdxKey) {
                        addIdxKey(idxFullName, oldIdxKey);
                        addIdxKey(idxFullName, newIdxKey);
                    }
                }
            } else {
                addIdxKey(idxFullName, secIdx.buildIndexKey(entry.baseRow, entry.encodedPk, table));
            }
        }
    }

    return summary;
}

/**
 * Restores pre-transaction GUC/searchPath state, releases any pinned MVCC snapshot,
 * and clears the active transaction on the session.
 * @param {Object|null} session - Session state object
 * @param {GucRegistry|null} gucs - Session GUC registry
 */
function rollbackTransactionState(session, gucs) {
    if (!session) return;
    const tx = session.transaction;
    if (tx) {
        releaseTransactionSnapshot(tx);
        if (tx.preTxSessionUser !== undefined) {
            session.user = tx.preTxSessionUser;
        }
        if (tx.preTxGucs && gucs) {
            gucs.restore(tx.preTxGucs);
            session.searchPath = gucs.getSearchPathArray();
            syncSessionRoleState(session, gucs, databaseManager);
        } else {
            syncSessionRoleState(session, gucs, databaseManager);
        }
    }
    session.transaction = null;
    session.closeNonHoldablePortals?.();
    getSessionRegistry().markTransactionEnd(session);
}

/**
 * Restores SET LOCAL GUCs/SESSION AUTHORIZATION and clears transaction state after COMMIT.
 * @param {Object} tx - Committed transaction object
 * @param {Object} session - Client session state object
 * @param {GucRegistry} gucs - Session GUC registry
 */
function finalizeCommittedSessionState(tx, session, gucs) {
    const registry = getSessionRegistry();
    if (Array.isArray(tx.pendingListenOps) && tx.pendingListenOps.length > 0 && session) {
        for (const op of tx.pendingListenOps) {
            if (op.op === 'LISTEN') {
                registry.subscribeChannel(session, op.channel);
            } else if (op.op === 'UNLISTEN') {
                if (op.all) {
                    registry.unsubscribeAll(session);
                } else {
                    registry.unsubscribeChannel(session, op.channel);
                }
            }
        }
        tx.pendingListenOps.length = 0;
    }
    const committedNotifications = Array.isArray(tx.pendingNotifications) ? [...tx.pendingNotifications] : [];
    const notifyDbName = session?.currentDatabase || 'relational';
    const senderPid = session?.backendPid ?? session?._activity?.pid ?? process.pid;

    releaseTransactionSnapshot(tx);
    if (tx.localGucs) {
        for (const [k, prevVal] of tx.localGucs.entries()) {
            gucs.values.set(k, prevVal);
        }
    }
    if (tx.localSessionUser !== undefined && session) {
        session.user = tx.localSessionUser;
    }
    gucs.set('transaction_isolation', gucs.get('default_transaction_isolation'));
    session.searchPath = gucs.getSearchPathArray();
    syncSessionRoleState(session, gucs, databaseManager);
    session.transaction = null;
    session.closeNonHoldablePortals?.();
    registry.markTransactionEnd(session);
    getMetricsRegistry().recordTransaction('commit');

    for (const notif of committedNotifications) {
        registry.publishNotification(senderPid, notif.channel, notif.payload, notifyDbName);
    }
}

/**
 * Aborts any in-progress transaction and releases any pinned MVCC snapshot when a client
 * disconnects, preventing abandoned sessions from pinning compaction GC indefinitely.
 * @param {Object|null} session - Client session state object
 */
export function cleanupSession(session) {
    if (!session) return;
    if (session.activeQueryController && !session.activeQueryController.signal.aborted) {
        session.activeQueryController.abort(createUserCancelError());
    }
    session.closeNonHoldablePortals?.();
    const gucs = session.gucs instanceof GucRegistry ? session.gucs : null;
    rollbackTransactionState(session, gucs);
    if (session._advisorySessionId && session._advisoryLockManagers instanceof Set) {
        for (const lm of session._advisoryLockManagers) {
            lm.releaseAllSessionAdvisoryLocks(session._advisorySessionId, true);
        }
        session._advisoryLockManagers.clear();
    }
    if (Array.isArray(session._statementAdvisoryTxIds) && session._statementAdvisoryTxIds.length > 0) {
        for (const { lockManager: lm, txId } of session._statementAdvisoryTxIds) {
            lm.releaseTransactionAdvisoryLocks(txId);
        }
        session._statementAdvisoryTxIds.length = 0;
    }
    const pid = session.backendPid ?? session._activity?.pid ?? null;
    getSessionRegistry().unsubscribeAll(session);
    if (pid !== null && pid !== undefined) {
        getSessionRegistry().unregisterSession(pid);
    }
}

getSessionRegistry().setDefaultTerminator(cleanupSession);

const TABLE_LOCK_STRENGTH = Object.freeze({
    'ACCESS SHARE': 1,
    'ROW SHARE': 2,
    'ROW EXCLUSIVE': 3,
    'SHARE UPDATE EXCLUSIVE': 4,
    'SHARE': 5,
    'SHARE ROW EXCLUSIVE': 6,
    'EXCLUSIVE': 7,
    'ACCESS EXCLUSIVE': 8
});

/**
 * Merge and sort `{ schemaName, tableName, mode }` lock requests deterministically,
 * keeping the strongest mode when the same table appears multiple times.
 * @param {Array<{ schemaName: string, tableName: string, mode: string }>} requests
 * @returns {Array<{ schemaName: string, tableName: string, mode: string }>}
 */
function mergeTableLockRequests(requests) {
    const byKey = new Map();
    for (const req of requests) {
        if (!req || !req.tableName) continue;
        const schemaName = req.schemaName || 'public';
        if (
            schemaName === '__func__' ||
            schemaName === '__derived__' ||
            schemaName === 'pg_catalog' ||
            schemaName === 'information_schema' ||
            schemaName.startsWith('rel_')
        ) {
            continue;
        }
        const key = `${schemaName}.${req.tableName}`;
        const prev = byKey.get(key);
        if (!prev || (TABLE_LOCK_STRENGTH[req.mode] || 0) > (TABLE_LOCK_STRENGTH[prev.mode] || 0)) {
            byKey.set(key, { schemaName, tableName: req.tableName, mode: req.mode });
        }
    }
    return [...byKey.entries()]
        .sort(([a], [b]) => (a < b ? -1 : (a > b ? 1 : 0)))
        .map(([, val]) => val);
}

/**
 * Collect all non-virtual base table lock requests referenced by a bound query or DML AST.
 * @param {Object|null} boundNode - Bound AST root
 * @param {Array<{ schemaName: string, tableName: string, mode: string }>} [extra=[]] - Additional explicit lock requests
 * @returns {Array<{ schemaName: string, tableName: string, mode: string }>}
 */
function collectBoundTableLocks(boundNode, extra = []) {
    const requests = [...extra];
    if (!boundNode || typeof boundNode !== 'object') {
        return mergeTableLockRequests(requests);
    }

    const visited = new WeakSet();
    const walk = (node, selectLockMode) => {
        if (!node || typeof node !== 'object') return;
        if (visited.has(node)) return;
        visited.add(node);

        if (Array.isArray(node)) {
            for (const item of node) {
                walk(item, selectLockMode);
            }
            return;
        }

        if (node.type === 'BoundUpdate' || node.type === 'BoundDelete') {
            if (node.table && !node.tableDescriptor?.isVirtual) {
                requests.push({
                    schemaName: node.schema ?? node.tableDescriptor?.schema ?? 'public',
                    tableName: node.tableDescriptor?.name ?? node.table,
                    mode: 'ROW EXCLUSIVE'
                });
            }
        } else if (node.type === 'BoundInsert') {
            if (node.table && !node.tableDescriptor?.isVirtual) {
                requests.push({
                    schemaName: node.schema ?? node.tableDescriptor?.schema ?? 'public',
                    tableName: node.tableDescriptor?.name ?? node.table,
                    mode: 'ROW EXCLUSIVE'
                });
            }
        } else if (node.type === 'BoundTable') {
            const td = node.tableDescriptor;
            if (node.table && !td?.isVirtual && !td?.isDerived && !td?.isTableFunction) {
                requests.push({
                    schemaName: node.schema ?? td?.schema ?? 'public',
                    tableName: td?.name ?? node.table,
                    mode: selectLockMode
                });
            }
        }

        const nextSelectMode = node.type === 'BoundSelect'
            ? (node.forLock ? 'ROW SHARE' : 'ACCESS SHARE')
            : selectLockMode;

        for (const [k, v] of Object.entries(node)) {
            if (k === 'tableDescriptor' || typeof v === 'function') continue;
            if (v && typeof v === 'object') {
                walk(v, nextSelectMode);
            }
        }
    };

    walk(boundNode, 'ACCESS SHARE');
    return mergeTableLockRequests(requests);
}

/**
 * Acquire table-level locks for a statement before executing (and before `commitMutex` for autocommit DDL/DML),
 * reusing the transaction's `txId` or an autocommit `ephemeralTxId` released in `finally`.
 * @param {Object} deps
 * @param {Array<{ schemaName: string, tableName: string, mode: string }>} lockRequests
 * @param {(waited: boolean) => Promise<any>} fn
 * @returns {Promise<any>}
 */
async function withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, fn) {
    const merged = mergeTableLockRequests(lockRequests);
    if (!lockManager || merged.length === 0) {
        return await fn(false);
    }

    const tx = session?.transaction || null;
    const timeoutMs = parseLockTimeoutMs(gucs.getOrNull('lock_timeout'));
    const signal = session?.activeQueryController?.signal ?? null;

    if (tx) {
        let anyWaited = false;
        for (const req of merged) {
            // eslint-disable-next-line no-await-in-loop
            const res = await lockManager.acquireTableLock(tx.txId, req.schemaName, req.tableName, req.mode, {
                timeoutMs,
                signal
            });
            if (res.waited) {
                anyWaited = true;
            }
        }
        return await fn(anyWaited);
    }

    const hadEphemeral = Boolean(session?._ephemeralTxId);
    const ephemeralTxId = session?._ephemeralTxId ?? txManager.allocateEphemeralTxId();
    if (session && !hadEphemeral) {
        session._ephemeralTxId = ephemeralTxId;
    }
    try {
        let anyWaited = false;
        for (const req of merged) {
            // eslint-disable-next-line no-await-in-loop
            const res = await lockManager.acquireTableLock(ephemeralTxId, req.schemaName, req.tableName, req.mode, {
                timeoutMs,
                signal
            });
            if (res.waited) {
                anyWaited = true;
            }
        }
        return await fn(anyWaited);
    } finally {
        if (!hadEphemeral) {
            if (session && session._ephemeralTxId === ephemeralTxId) {
                session._ephemeralTxId = null;
            }
            lockManager.releaseAll(ephemeralTxId);
        }
    }
}

/**
 * Acquire the appropriate MVCC read snapshot for a query/DML statement and run `fn(readTs)`.
 * - REPEATABLE READ & SERIALIZABLE: lazily acquire and pin a single transaction snapshot on the
 *   first non-transaction-control statement, held until COMMIT/ROLLBACK/abort/disconnect.
 * - READ COMMITTED, READ UNCOMMITTED & autocommit: acquire a fresh statement snapshot and
 *   release it immediately in `finally`.
 * @param {import('./TransactionManager.js').TransactionManager} txManager
 * @param {Object|null} session
 * @param {(readTs: number) => Promise<any>} fn
 * @returns {Promise<any>}
 */
async function withStatementSnapshot(txManager, session, fn) {
    const tx = session?.transaction || null;
    if (tx) {
        tx.hasExecutedStatement = true;
        if (tx.isolationLevel === 'repeatable read' || tx.isolationLevel === 'serializable') {
            if (!tx.snapshot) {
                tx.snapshot = txManager.acquireSnapshot();
            }
            if (tx.isolationLevel === 'serializable' && tx.ssiManager && !tx.ssiRegistered) {
                tx.ssiManager.registerTransaction(tx.txId, tx.snapshot.readTs);
                tx.ssiRegistered = true;
            }
            return await fn(tx.snapshot.readTs);
        }
    }

    const stmtSnapshot = txManager.acquireSnapshot();
    try {
        return await fn(stmtSnapshot.readTs);
    } finally {
        txManager.releaseSnapshot(stmtSnapshot);
    }
}

export const MAX_PREPARED_STATEMENTS = 1024;

/**
 * Ensures the session carries a shared per-connection prepared-statement map used by
 * both SQL `PREPARE`/`EXECUTE`/`DEALLOCATE` and PgWire Extended Query `Parse`/`Bind`/`Close`.
 * @param {Object|null} session - Active client session
 * @returns {Map<string, Object>}
 */
function ensureSessionPreparedStatements(session) {
    if (!session) {
        return new Map();
    }
    if (!(session.preparedStatements instanceof Map)) {
        session.preparedStatements = new Map();
    }
    return session.preparedStatements;
}

/**
 * Computes the standard PostgreSQL CommandComplete tag for an inner prepared statement result.
 * @param {Object} innerAst - Parsed AST of the prepared statement
 * @param {Object} resObj - Parsed result object returned by execution
 * @returns {string}
 */
function resolvePreparedCommandTag(innerAst, resObj) {
    if (resObj?.command) {
        return resObj.command;
    }
    if (!innerAst?.type) {
        return 'SELECT 0';
    }
    if (innerAst.type === 'SELECT_STATEMENT' || innerAst.type === 'SET_OPERATION') {
        const count = Array.isArray(resObj?.rows) ? resObj.rows.length : (resObj?.rowCount ?? 0);
        return `SELECT ${count}`;
    }
    if (innerAst.type === 'INSERT_INTO_EXPRESSION') {
        return `INSERT 0 ${resObj?.rowCount ?? 0}`;
    }
    if (innerAst.type === 'UPDATE_STATEMENT') {
        return `UPDATE ${resObj?.rowCount ?? 0}`;
    }
    if (innerAst.type === 'DELETE_STATEMENT') {
        return `DELETE ${resObj?.rowCount ?? 0}`;
    }
    return innerAst.type;
}

/**
 * Creates a streaming portal cursor for a bound SELECT or SET_OPERATION statement,
 * holding table locks (ephemeral for autocommit, transaction-scoped inside transactions)
 * and an MVCC snapshot until the cursor naturally exhausts or `close()` is invoked.
 *
 * @param {Object} opts
 * @returns {Promise<{ status: 'ok', portalCursor: Object }>}
 */
async function createBoundSelectPortalCursor({
    boundNode,
    rebindAst,
    planExecutor,
    lockManager,
    txManager,
    gucs,
    session,
    params
}) {
    const lockRequests = mergeTableLockRequests(collectBoundTableLocks(boundNode));
    const tx = session?.transaction || null;
    const timeoutMs = parseLockTimeoutMs(gucs.getOrNull('lock_timeout'));
    const signal = session?.activeQueryController?.signal ?? null;

    let ownedEphemeralTxId = null;
    let ownedSnapshot = null;
    let cursorIterator = null;
    let closed = false;

    const releaseResources = async () => {
        if (closed) return;
        closed = true;
        // Release MVCC snapshot and ephemeral table locks synchronously first so
        // synchronous transaction-end/disconnect cleanup never leaves pinned resources.
        if (ownedSnapshot) {
            const snap = ownedSnapshot;
            ownedSnapshot = null;
            txManager.releaseSnapshot(snap);
        }
        if (ownedEphemeralTxId !== null) {
            const txId = ownedEphemeralTxId;
            ownedEphemeralTxId = null;
            lockManager?.releaseAll(txId);
        }
        const iter = cursorIterator;
        cursorIterator = null;
        if (iter && typeof iter.return === 'function') {
            try {
                await iter.return();
            } catch {
                // Best-effort iterator unwind during portal cleanup
            }
        }
    };

    try {
        let anyWaited = false;
        if (lockManager && lockRequests.length > 0) {
            const lockTxId = tx ? tx.txId : txManager.allocateEphemeralTxId();
            if (!tx) {
                ownedEphemeralTxId = lockTxId;
            }
            for (const req of lockRequests) {
                // eslint-disable-next-line no-await-in-loop
                const res = await lockManager.acquireTableLock(lockTxId, req.schemaName, req.tableName, req.mode, {
                    timeoutMs,
                    signal
                });
                if (res.waited) {
                    anyWaited = true;
                }
            }
        }

        const curBound = anyWaited ? rebindAst() : boundNode;

        let readTs;
        if (tx) {
            tx.hasExecutedStatement = true;
            if (tx.isolationLevel === 'repeatable read' || tx.isolationLevel === 'serializable') {
                if (!tx.snapshot) {
                    tx.snapshot = txManager.acquireSnapshot();
                }
                if (tx.isolationLevel === 'serializable' && tx.ssiManager && !tx.ssiRegistered) {
                    tx.ssiManager.registerTransaction(tx.txId, tx.snapshot.readTs);
                    tx.ssiRegistered = true;
                }
                readTs = tx.snapshot.readTs;
            } else {
                ownedSnapshot = txManager.acquireSnapshot();
                readTs = ownedSnapshot.readTs;
            }
        } else {
            ownedSnapshot = txManager.acquireSnapshot();
            readTs = ownedSnapshot.readTs;
        }

        const { meta, iterator } = await planExecutor.createSelectCursor(curBound, session, readTs, params);
        cursorIterator = iterator;

        const lookahead = { hasRow: false, row: null };
        let totalRowsEmitted = 0;

        const pullNext = async () => {
            if (closed || !cursorIterator) {
                return { done: true, value: undefined };
            }
            try {
                const step = await cursorIterator.next();
                if (step.done) {
                    await releaseResources();
                }
                return step;
            } catch (err) {
                await releaseResources();
                throw err;
            }
        };

        return {
            status: 'ok',
            portalCursor: {
                meta,
                commandPrefix: 'SELECT',
                get totalRowsEmitted() {
                    return totalRowsEmitted;
                },
                get isClosed() {
                    return closed;
                },
                /**
                 * Streams up to `maxRows` rows (0 = unlimited) to `onRow` without materializing
                 * the result set, peeking at most one lookahead row to detect exact EOF vs suspension.
                 * @param {number} maxRows
                 * @param {(row: Array<*>) => Promise<void>} onRow
                 * @returns {Promise<{ suspended: boolean, commandTag: string }>}
                 */
                async fetch(maxRows, onRow) {
                    let emittedThisCall = 0;
                    const unlimited = !maxRows || maxRows <= 0;

                    while (unlimited || emittedThisCall < maxRows) {
                        let row;
                        if (lookahead.hasRow) {
                            row = lookahead.row;
                            lookahead.hasRow = false;
                            lookahead.row = null;
                        } else {
                            // eslint-disable-next-line no-await-in-loop
                            const step = await pullNext();
                            if (step.done) {
                                return { suspended: false, commandTag: `SELECT ${totalRowsEmitted}` };
                            }
                            row = step.value;
                        }
                        emittedThisCall++;
                        totalRowsEmitted++;
                        // eslint-disable-next-line no-await-in-loop
                        await onRow(row);
                    }

                    // Peek 1 row ahead so exact-count fetches emit CommandComplete instead of PortalSuspended
                    if (!lookahead.hasRow) {
                        const peek = await pullNext();
                        if (peek.done) {
                            return { suspended: false, commandTag: `SELECT ${totalRowsEmitted}` };
                        }
                        lookahead.hasRow = true;
                        lookahead.row = peek.value;
                    }
                    return { suspended: true, commandTag: `SELECT ${totalRowsEmitted}` };
                },
                close: releaseResources
            }
        };
    } catch (err) {
        await releaseResources();
        throw err;
    }
}

/**
 * Evaluate the DEFAULT expression (or SERIAL sequence nextval) for an omitted/DEFAULT INSERT or COPY column.
 * @param {Object} table - Target TableDescriptor
 * @param {Object} colDef - Target ColumnDescriptor
 * @param {string} schemaName - Resolved schema name
 * @param {import('../catalog/Catalog.js').Catalog} catalog - Database catalog
 * @param {Map<string, Object>} tables - Catalog tables map
 * @param {string[]} searchPath - Active search path
 * @param {Object|null} session - Client session
 * @returns {Promise<*>}
 */
async function evaluateInsertDefault(table, colDef, schemaName, catalog, tables, searchPath, session) {
    if (colDef && colDef.isSerial && !colDef.hasDefault) {
        if (databaseManager.isStandby()) {
            throw new ValidationError('cannot execute nextval() in a read-only transaction', '25006');
        }
        const seqKey = colDef.sequenceName || `${schemaName}.${table.name}_${colDef.name}_seq`;
        const { key, value } = await catalog.nextval(seqKey, searchPath);
        if (session) {
            if (!session.sequenceValues) session.sequenceValues = new Map();
            session.sequenceValues.set(key, value);
            session.lastSequenceValue = value;
        }
        return value;
    }
    return evaluateColumnDefault(colDef, tables, session);
}

/**
 * Scan all MVCC-visible rows for a single table, merging uncommitted writes/deletes from `overlay`.
 * @param {Object} params
 * @returns {Promise<Array<{ key: string, encodedPk: string, row: Array<*>, txId: number|null }>>}
 */
async function collectVisibleTableRows({ lsm, schemaName, tableName, readTs, overlay, session = null }) {
    const overlayForTable = new Map();
    if (overlay && overlay.size > 0) {
        for (const [storageKey, entry] of overlay.entries()) {
            if (entry.schemaName === schemaName && entry.tableName === tableName) {
                overlayForTable.set(storageKey, entry);
            }
        }
    }

    const { startKey, endKey } = buildRowScanRange(tableName, schemaName);
    const seenKeys = new Set();
    const rows = [];
    let iter = 0;

    for await (const entry of lsm.scanVersioned(startKey, endKey, readTs)) {
        if ((++iter & 0xff) === 0) {
            await checkCancellationAndYield(session, iter);
        }
        const keyParts = entry.key.split(':');
        const encodedPk = keyParts.slice(2).join(':');
        if (overlayForTable.has(entry.key)) {
            seenKeys.add(entry.key);
            const ov = overlayForTable.get(entry.key);
            if (ov.type === 'put') {
                rows.push({
                    key: entry.key,
                    encodedPk,
                    row: ov.row,
                    txId: ov.baseTxId ?? entry.txId
                });
            }
        } else {
            rows.push({
                key: entry.key,
                encodedPk,
                row: fromStorageRow(entry.value),
                txId: entry.txId
            });
        }
    }

    for (const [storageKey, ov] of overlayForTable.entries()) {
        if (!seenKeys.has(storageKey) && ov.type === 'put') {
            rows.push({
                key: storageKey,
                encodedPk: ov.encodedPk,
                row: ov.row,
                txId: ov.baseTxId ?? null
            });
        }
    }

    return rows;
}

/**
 * Validate PK/UNIQUE/FK constraints and durably commit (or stage into `tx.writeOverlay`)
 * a batch of fully cast rows for `INSERT` and `COPY ... FROM STDIN`.
 * @param {Object} params
 * @returns {Promise<void>}
 */
async function insertValidatedRows({
    rows, table, schemaName, tableName, catalog, lsm, indexManager,
    unifiedWal, commitMutex, txManager, lockManager, ssiManager, gucs, session
}) {
    if (!rows || rows.length === 0) {
        return;
    }

    const lockTimeoutMs = parseLockTimeoutMs(gucs.getOrNull('lock_timeout'));
    const pkColNames = table.getPrimaryKeyColumns();
    const pkColIndices = pkColNames.map(name => table.columns.findIndex(c => c.name === name));
    const pkColDefs = pkColIndices.map(idx => table.columns[idx]);
    const hasPk = pkColIndices.length > 0 && pkColIndices.every(idx => idx >= 0);
    const pkLabel = pkColNames.join(', ');

    if (session && session.transaction) {
        await withStatementSnapshot(txManager, session, async (readTs) => {
            const tx = session.transaction;
            const stagedOverlay = new Map(tx.writeOverlay);
            const excludedIndexNames = getSupersededIndexNames(tx.catalogOverlay);
            const hasOverlayDdl = hasCatalogOverlay(tx);

            // When ALTER TABLE ADD PRIMARY KEY was staged on an already-committed table,
            // pre-existing committed rows on disk still live under UUID keys until COMMIT.
            let uncommittedPkSet = null;
            if (hasPk && table.hasUncommittedPk) {
                uncommittedPkSet = new Set();
                const visibleRows = await collectVisibleTableRows({
                    lsm,
                    schemaName,
                    tableName,
                    readTs,
                    overlay: stagedOverlay,
                    session
                });
                for (const vr of visibleRows) {
                    const pkVals = pkColIndices.map(i => vr.row[i]);
                    uncommittedPkSet.add(encodeCompositePrimaryKey(pkVals, pkColDefs));
                }
            }

            const collectTableOverlayState = () => {
                const overlayExcludedPKs = new Set();
                const overlayAddedRows = [];
                for (const entry of stagedOverlay.values()) {
                    if (entry.schemaName === schemaName && entry.tableName === tableName) {
                        if (!entry.isNew) {
                            overlayExcludedPKs.add(entry.encodedPk);
                        }
                        if (entry.type === 'put') {
                            overlayAddedRows.push({ encodedPk: entry.encodedPk, row: entry.row });
                        }
                    }
                }
                return { overlayExcludedPKs, overlayAddedRows };
            };

            const prepared = [];
            const lockKeys = new Set();
            for (const row of rows) {
                let encodedPk;
                let storageKey;
                if (hasPk) {
                    const pkValues = [];
                    for (let i = 0; i < pkColIndices.length; i++) {
                        const pkValue = row[pkColIndices[i]];
                        if (pkValue === null || pkValue === undefined) {
                            throw new ValidationError(
                                `NULL value not allowed for primary key column ${pkColNames[i]}`,
                                '23502',
                                { schemaName, tableName, columnName: pkColNames[i] }
                            );
                        }
                        pkValues.push(pkValue);
                    }
                    encodedPk = encodeCompositePrimaryKey(pkValues, pkColDefs);
                    storageKey = buildRowKey(tableName, encodedPk, schemaName);
                    lockKeys.add(storageKey);
                } else {
                    encodedPk = getActiveEnv().rng.randomUUID();
                    storageKey = buildRowKey(tableName, encodedPk, schemaName);
                }
                prepared.push({ row, encodedPk, storageKey });
            }

            const sortedLockKeys = [...lockKeys].sort();
            const signal = session?.activeQueryController?.signal ?? null;
            for (const lockKey of sortedLockKeys) {
                // eslint-disable-next-line no-await-in-loop
                await lockManager.acquire(tx.txId, lockKey, 'EXCLUSIVE', { timeoutMs: lockTimeoutMs, signal });
            }

            const pkConstraintName = table.primaryKeyConstraintName || `${tableName}_pkey`;
            let txInsertIter = 0;
            for (const { row, encodedPk, storageKey } of prepared) {
                if ((++txInsertIter & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(session, txInsertIter);
                }
                if (hasPk) {
                    if (uncommittedPkSet) {
                        if (uncommittedPkSet.has(encodedPk)) {
                            throw new ValidationError(
                                `Duplicate key value violates unique constraint on ${pkLabel}`,
                                '23505',
                                { schemaName, tableName, constraintName: pkConstraintName }
                            );
                        }
                        uncommittedPkSet.add(encodedPk);
                    } else {
                        const existingOv = stagedOverlay.get(storageKey);
                        if (existingOv && existingOv.type === 'put') {
                            throw new ValidationError(
                                `Duplicate key value violates unique constraint on ${pkLabel}`,
                                '23505',
                                { schemaName, tableName, constraintName: pkConstraintName }
                            );
                        }
                        if (!existingOv) {
                            // eslint-disable-next-line no-await-in-loop
                            const existing = await lsm.getVersionedWithMeta(storageKey, Infinity);
                            if (existing !== null) {
                                throw new ValidationError(
                                    `Duplicate key value violates unique constraint on ${pkLabel}`,
                                    '23505',
                                    { schemaName, tableName, constraintName: pkConstraintName }
                                );
                            }
                        }
                    }
                    if (tx.isolationLevel === 'serializable' && tx.ssiRegistered && ssiManager) {
                        ssiManager.recordReadKey(tx.txId, storageKey);
                    }
                }

                const { overlayExcludedPKs, overlayAddedRows } = collectTableOverlayState();
                // eslint-disable-next-line no-await-in-loop
                const uniqueViolation = await indexManager.checkUniqueConstraints(
                    row, table, tableName, null, schemaName,
                    { readTs, overlayExcludedPKs, overlayAddedRows, excludedIndexNames }
                );
                if (uniqueViolation.violated) {
                    throw new ValidationError(
                        `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                        '23505',
                        { schemaName, tableName, constraintName: uniqueViolation.indexName }
                    );
                }
                if (hasOverlayDdl) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkOverlayUniqueConstraints({
                        row,
                        table,
                        schemaName,
                        tableName,
                        excludeEncodedPk: null,
                        catalogOverlay: tx.catalogOverlay,
                        lsm,
                        readTs,
                        txWriteOverlay: stagedOverlay
                    });
                }

                const prevDel = stagedOverlay.get(storageKey);
                if (prevDel && prevDel.type === 'del') {
                    stagedOverlay.set(storageKey, {
                        type: 'put',
                        schemaName,
                        tableName,
                        encodedPk,
                        row,
                        baseRow: prevDel.baseRow,
                        baseTxId: prevDel.baseTxId,
                        isNew: false
                    });
                } else {
                    stagedOverlay.set(storageKey, {
                        type: 'put',
                        schemaName,
                        tableName,
                        encodedPk,
                        row,
                        baseRow: null,
                        baseTxId: null,
                        isNew: true
                    });
                }

                if (Array.isArray(table.foreignKeys) && table.foreignKeys.length > 0) {
                    const ssiTxId = (tx.isolationLevel === 'serializable' && tx.ssiRegistered && ssiManager)
                        ? tx.txId
                        : null;
                    // eslint-disable-next-line no-await-in-loop
                    await ForeignKeyManager.validateChildRow({
                        childTable: table,
                        childSchema: schemaName,
                        childRow: row,
                        catalog,
                        lsm,
                        indexManager,
                        readTs,
                        overlay: stagedOverlay,
                        ssiManager,
                        ssiTxId,
                        tx,
                        session
                    });
                }
            }

            tx.writeOverlay = stagedOverlay;
        });
        return;
    }

    const batchPkSet = hasPk ? new Set() : null;
    const preparedRows = [];

    const pkConstraintName = table.primaryKeyConstraintName || `${tableName}_pkey`;
    for (const row of rows) {
        let key;
        let encodedPk;
        if (hasPk) {
            const pkValues = [];
            for (let i = 0; i < pkColIndices.length; i++) {
                const pkValue = row[pkColIndices[i]];
                if (pkValue === null || pkValue === undefined) {
                    throw new ValidationError(
                        `NULL value not allowed for primary key column ${pkColNames[i]}`,
                        '23502',
                        { schemaName, tableName, columnName: pkColNames[i] }
                    );
                }
                pkValues.push(pkValue);
            }
            encodedPk = encodeCompositePrimaryKey(pkValues, pkColDefs);
            key = buildRowKey(tableName, encodedPk, schemaName);

            if (batchPkSet.has(encodedPk)) {
                throw new ValidationError(
                    `Duplicate key value violates unique constraint on ${pkLabel}`,
                    '23505',
                    { schemaName, tableName, constraintName: pkConstraintName }
                );
            }
            batchPkSet.add(encodedPk);
        } else {
            encodedPk = getActiveEnv().rng.randomUUID();
            key = buildRowKey(tableName, encodedPk, schemaName);
        }
        preparedRows.push({ key, encodedPk, row });
    }

    const ownsEphemeralLock = hasPk && !session?._ephemeralTxId;
    const ephemeralTxId = hasPk ? (session?._ephemeralTxId ?? txManager.allocateEphemeralTxId()) : null;
    try {
        if (ephemeralTxId !== null) {
            const sortedKeys = preparedRows.map(p => p.key).sort();
            const signal = session?.activeQueryController?.signal ?? null;
            for (const key of sortedKeys) {
                // eslint-disable-next-line no-await-in-loop
                await lockManager.acquire(ephemeralTxId, key, 'EXCLUSIVE', { timeoutMs: lockTimeoutMs, signal });
            }
        }

        // Wait for LSM write capacity outside commitMutex so write stalls do not freeze unrelated commits
        if (typeof unifiedWal.waitForWriteCapacity === 'function') {
            await unifiedWal.waitForWriteCapacity(collectTargetLsmNames(catalog, [{ schemaName, tableName }]));
        }

        const commitResult = await commitMutex.runExclusive(async () => {
            const batchAddedRows = [];
            const batchOverlay = (Array.isArray(table.foreignKeys) && table.foreignKeys.length > 0)
                ? new Map()
                : null;

            let autoInsertIter = 0;
            for (const { key, encodedPk, row } of preparedRows) {
                if ((++autoInsertIter & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(session, autoInsertIter);
                }
                if (hasPk) {
                    // eslint-disable-next-line no-await-in-loop
                    const existing = await lsm.getVersionedWithMeta(key, Infinity);
                    if (existing !== null) {
                        throw new ValidationError(
                            `Duplicate key value violates unique constraint on ${pkLabel}`,
                            '23505',
                            { schemaName, tableName, constraintName: pkConstraintName }
                        );
                    }
                }

                // eslint-disable-next-line no-await-in-loop
                const uniqueViolation = await indexManager.checkUniqueConstraints(
                    row, table, tableName, null, schemaName,
                    { readTs: Infinity, overlayAddedRows: batchAddedRows }
                );
                if (uniqueViolation.violated) {
                    throw new ValidationError(
                        `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                        '23505',
                        { schemaName, tableName, constraintName: uniqueViolation.indexName }
                    );
                }

                batchAddedRows.push({ encodedPk, row });
                if (batchOverlay) {
                    batchOverlay.set(key, {
                        type: 'put',
                        schemaName,
                        tableName,
                        encodedPk,
                        row,
                        baseRow: null,
                        baseTxId: null,
                        isNew: true
                    });
                    // eslint-disable-next-line no-await-in-loop
                    await ForeignKeyManager.validateChildRow({
                        childTable: table,
                        childSchema: schemaName,
                        childRow: row,
                        catalog,
                        lsm,
                        indexManager,
                        readTs: Infinity,
                        overlay: batchOverlay,
                        session
                    });
                }
            }

            const commitTs = await txManager.allocateCommitTs();
            const primaryEntries = [];
            const allIndexEntries = new Map();

            for (const { key, encodedPk, row } of preparedRows) {
                primaryEntries.push({
                    type: 'put',
                    key: encodeVersionedKey(key, commitTs),
                    value: toStorageRow(row)
                });

                const rowIndexEntries = indexManager.buildInsertEntriesGrouped(
                    row, encodedPk, table, tableName, schemaName, commitTs
                );
                for (const [indexName, entries] of rowIndexEntries) {
                    if (!allIndexEntries.has(indexName)) {
                        allIndexEntries.set(indexName, []);
                    }
                    allIndexEntries.get(indexName).push(...entries);
                }
            }

            const lsmBatches = new Map();
            lsmBatches.set('primary', primaryEntries);
            for (const [indexName, entries] of allIndexEntries) {
                lsmBatches.set(indexName, entries);
            }
            txManager.registerPendingCommit(commitTs);
            try {
                const { durabilityPromise } = await unifiedWal.stageMultiLSMBatch(lsmBatches, {
                    syncCommitMode: gucs.getOrNull('synchronous_commit'),
                    skipBackpressureWait: true
                });
                return { durabilityPromise, commitTs };
            } catch (err) {
                txManager.abortPendingCommit(commitTs);
                await txManager.persistAbortedCommits().catch(() => {});
                throw err;
            }
        });

        try {
            await commitResult.durabilityPromise;
        } catch (err) {
            txManager.abortPendingCommit(commitResult.commitTs);
            await txManager.persistAbortedCommits().catch(() => {});
            throw err;
        }
        txManager.publishCommitTs(commitResult.commitTs);
        catalog.updateStats(`${schemaName}.${tableName}`, rows.length);
    } finally {
        if (ownsEphemeralLock && ephemeralTxId !== null) {
            lockManager.releaseAll(ephemeralTxId);
        }
    }
}

/**
 * Execute an `INSERT ... ON CONFLICT` batch atomically against either an active transaction's
 * write overlay or a fresh autocommit WAL batch, returning the inserted and updated rows in order.
 * @param {Object} params
 * @returns {Promise<{ affectedRows: Array<Array<*>>, insertedCount: number, updatedCount: number }>}
 */
async function upsertValidatedRows({
    rows, table, schemaName, tableName, targetAlias, onConflict,
    catalog, tables, searchPath, lsm, indexManager, unifiedWal,
    commitMutex, txManager, lockManager, ssiManager, gucs, session,
    params, planExecutor
}) {
    if (!rows || rows.length === 0) {
        return { affectedRows: [], insertedCount: 0, updatedCount: 0 };
    }

    const effectiveAlias = targetAlias || tableName;
    const lockTimeoutMs = parseLockTimeoutMs(gucs.getOrNull('lock_timeout'));
    const signal = session?.activeQueryController?.signal ?? null;
    const pkColNames = table.getPrimaryKeyColumns();
    const pkColIndices = pkColNames.map(name => table.columns.findIndex(c => c.name === name));
    const pkColDefs = pkColIndices.map(idx => table.columns[idx]);
    const pkColIndexSet = new Set(pkColIndices.filter(idx => idx >= 0));
    const hasPk = pkColIndices.length > 0 && pkColIndices.every(idx => idx >= 0);
    const pkLabel = pkColNames.join(', ');
    const arbiter = onConflict.arbiter;
    const arbiterIndexSet = arbiter.type === 'ANY' ? null : new Set(arbiter.matchedIndexNames || []);
    const conflictEvalColumns = [
        ...table.columns.map((c, idx) => ({
            ...c,
            schemaName,
            tableName,
            tableAlias: effectiveAlias,
            relativeIndex: idx
        })),
        ...table.columns.map((c, idx) => ({
            ...c,
            schemaName: '__excluded__',
            tableName: 'excluded',
            tableAlias: 'excluded',
            relativeIndex: idx
        }))
    ];

    const collectOverlayTableState = (stagedOverlay) => {
        const overlayExcludedPKs = new Set();
        const overlayAddedRows = [];
        for (const entry of stagedOverlay.values()) {
            if (entry.schemaName === schemaName && entry.tableName === tableName) {
                if (!entry.isNew) {
                    overlayExcludedPKs.add(entry.encodedPk);
                }
                if (entry.type === 'put') {
                    overlayAddedRows.push({ encodedPk: entry.encodedPk, row: entry.row });
                }
            }
        }
        return { overlayExcludedPKs, overlayAddedRows };
    };

    const computeProposedPk = (row) => {
        if (!hasPk) {
            const encodedPk = getActiveEnv().rng.randomUUID();
            return { encodedPk, storageKey: buildRowKey(tableName, encodedPk, schemaName) };
        }
        const pkValues = [];
        for (let i = 0; i < pkColIndices.length; i++) {
            const pkValue = row[pkColIndices[i]];
            if (pkValue === null || pkValue === undefined) {
                throw new ValidationError(
                    `NULL value not allowed for primary key column ${pkColNames[i]}`,
                    '23502',
                    { schemaName, tableName, columnName: pkColNames[i] }
                );
            }
            pkValues.push(pkValue);
        }
        const encodedPk = encodeCompositePrimaryKey(pkValues, pkColDefs);
        return { encodedPk, storageKey: buildRowKey(tableName, encodedPk, schemaName) };
    };

    const findConflictingPkKey = async ({
        row, proposedEncodedPk, proposedStorageKey, stagedOverlay, constraintReadTs,
        hasOverlayDdl, excludedIndexNames, uncommittedPkMap, checkOnlyIndices, tx
    }) => {
        const checkPk = checkOnlyIndices === null ? (arbiter.type === 'ANY' || arbiter.matchPrimaryKey) : false;
        if (checkPk && hasPk) {
            if (uncommittedPkMap) {
                const uncommittedHit = uncommittedPkMap.get(proposedEncodedPk);
                if (uncommittedHit) {
                    return uncommittedHit.storageKey;
                }
            } else {
                const ov = stagedOverlay.get(proposedStorageKey);
                if (ov) {
                    if (ov.type === 'put') {
                        return proposedStorageKey;
                    }
                } else {
                    const existing = await lsm.getVersionedWithMeta(proposedStorageKey, constraintReadTs);
                    if (tx?.isolationLevel === 'serializable' && tx.ssiRegistered && ssiManager) {
                        ssiManager.recordReadKey(tx.txId, proposedStorageKey);
                    }
                    if (existing !== null) {
                        return proposedStorageKey;
                    }
                }
            }
        }

        const idxFilter = checkOnlyIndices === null ? arbiterIndexSet : checkOnlyIndices;
        const shouldCheckIndices = idxFilter === null || idxFilter.size > 0;
        if (shouldCheckIndices) {
            const { overlayExcludedPKs, overlayAddedRows } = collectOverlayTableState(stagedOverlay);
            const idxHit = await indexManager.checkUniqueConstraints(
                row, table, tableName, null, schemaName,
                {
                    readTs: constraintReadTs,
                    overlayExcludedPKs,
                    overlayAddedRows,
                    excludedIndexNames,
                    onlyIndexNames: idxFilter
                }
            );
            if (idxHit.violated) {
                return buildRowKey(tableName, idxHit.conflictingPK, schemaName);
            }
            if (hasOverlayDdl) {
                const ovIdxHit = await findOverlayUniqueViolation({
                    row,
                    table,
                    schemaName,
                    tableName,
                    excludeEncodedPk: null,
                    catalogOverlay: tx.catalogOverlay,
                    lsm,
                    readTs: constraintReadTs,
                    txWriteOverlay: stagedOverlay,
                    onlyIndexNames: idxFilter
                });
                if (ovIdxHit.violated) {
                    return buildRowKey(tableName, ovIdxHit.conflictingPK, schemaName);
                }
            }
        }

        return null;
    };

    const processUpsertBatch = async ({
        stagedOverlay, readTs, constraintReadTs, isSnapshotIsolation, hasOverlayDdl,
        excludedIndexNames, tx, lockTxId, canAcquireLocks, uncommittedPkMap = null
    }) => {
        const affectedTargetKeys = new Set();
        const affectedRows = [];
        let insertedCount = 0;
        let updatedCount = 0;
        const hasParentRefs = ForeignKeyManager.findReferencingForeignKeys(catalog, schemaName, tableName).length > 0;
        const ssiTxId = (tx && tx.isolationLevel === 'serializable' && tx.ssiRegistered && ssiManager)
            ? tx.txId
            : null;
        const subqueryExecutor = planExecutor
            ? (boundSelect, outerRow, outerColumns, options) =>
                planExecutor.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params, options)
            : null;

        for (const proposedRow of rows) {
            const { encodedPk: proposedEncodedPk, storageKey: proposedStorageKey } = computeProposedPk(proposedRow);

            // Check conflict target arbiters first so rows violating both an arbiter unique index
            // and a non-arbiter constraint resolve through the specified conflict handler.
            // eslint-disable-next-line no-await-in-loop
            const conflictingStorageKey = await findConflictingPkKey({
                row: proposedRow,
                proposedEncodedPk,
                proposedStorageKey,
                stagedOverlay,
                constraintReadTs,
                hasOverlayDdl,
                excludedIndexNames,
                uncommittedPkMap,
                checkOnlyIndices: null,
                tx
            });

            if (conflictingStorageKey === null) {
                // Verify remaining non-arbiter PK / UNIQUE constraints before inserting
                if (hasPk && arbiter.type !== 'ANY' && !arbiter.matchPrimaryKey) {
                    const pkConflict = uncommittedPkMap
                        ? Boolean(uncommittedPkMap.get(proposedEncodedPk))
                        : (stagedOverlay.has(proposedStorageKey)
                            ? stagedOverlay.get(proposedStorageKey).type === 'put'
                            // eslint-disable-next-line no-await-in-loop
                            : (await lsm.getVersionedWithMeta(proposedStorageKey, constraintReadTs)) !== null);
                    if (tx?.isolationLevel === 'serializable' && tx.ssiRegistered && ssiManager && !uncommittedPkMap) {
                        ssiManager.recordReadKey(tx.txId, proposedStorageKey);
                    }
                    if (pkConflict) {
                        const pkConstraintName = table.primaryKeyConstraintName || `${tableName}_pkey`;
                        throw new ValidationError(
                            `Duplicate key value violates unique constraint on ${pkLabel}`,
                            '23505',
                            { schemaName, tableName, constraintName: pkConstraintName }
                        );
                    }
                }

                const { overlayExcludedPKs, overlayAddedRows } = collectOverlayTableState(stagedOverlay);
                // eslint-disable-next-line no-await-in-loop
                const otherUniqueViolation = await indexManager.checkUniqueConstraints(
                    proposedRow, table, tableName, null, schemaName,
                    { readTs: constraintReadTs, overlayExcludedPKs, overlayAddedRows, excludedIndexNames }
                );
                if (otherUniqueViolation.violated) {
                    throw new ValidationError(
                        `Duplicate key value violates unique constraint on index ${otherUniqueViolation.indexName}`,
                        '23505',
                        { schemaName, tableName, constraintName: otherUniqueViolation.indexName }
                    );
                }
                if (hasOverlayDdl) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkOverlayUniqueConstraints({
                        row: proposedRow,
                        table,
                        schemaName,
                        tableName,
                        excludeEncodedPk: null,
                        catalogOverlay: tx.catalogOverlay,
                        lsm,
                        readTs: constraintReadTs,
                        txWriteOverlay: stagedOverlay
                    });
                }

                const prevDel = stagedOverlay.get(proposedStorageKey);
                if (prevDel && prevDel.type === 'del') {
                    stagedOverlay.set(proposedStorageKey, {
                        type: 'put',
                        schemaName,
                        tableName,
                        encodedPk: proposedEncodedPk,
                        row: proposedRow,
                        baseRow: prevDel.baseRow,
                        baseTxId: prevDel.baseTxId,
                        isNew: false
                    });
                } else {
                    stagedOverlay.set(proposedStorageKey, {
                        type: 'put',
                        schemaName,
                        tableName,
                        encodedPk: proposedEncodedPk,
                        row: proposedRow,
                        baseRow: null,
                        baseTxId: null,
                        isNew: true
                    });
                }
                if (uncommittedPkMap && hasPk) {
                    uncommittedPkMap.set(proposedEncodedPk, { storageKey: proposedStorageKey, row: proposedRow });
                }

                if (Array.isArray(table.foreignKeys) && table.foreignKeys.length > 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await ForeignKeyManager.validateChildRow({
                        childTable: table,
                        childSchema: schemaName,
                        childRow: proposedRow,
                        catalog,
                        lsm,
                        indexManager,
                        readTs: constraintReadTs,
                        overlay: stagedOverlay,
                        ssiManager,
                        ssiTxId,
                        tx
                    });
                }

                affectedTargetKeys.add(proposedStorageKey);
                affectedRows.push(proposedRow);
                insertedCount++;
                continue;
            }

            if (onConflict.action === 'DO_NOTHING') {
                continue;
            }

            if (affectedTargetKeys.has(conflictingStorageKey)) {
                throw new ValidationError('ON CONFLICT DO UPDATE command cannot affect row a second time', '21000');
            }

            if (canAcquireLocks && lockManager && lockTxId !== null && !lockManager.hasLock(lockTxId, conflictingStorageKey)) {
                // eslint-disable-next-line no-await-in-loop
                await lockManager.acquire(lockTxId, conflictingStorageKey, 'EXCLUSIVE', { timeoutMs: lockTimeoutMs, signal });
            }

            let existingRow;
            let existingBaseRow = null;
            let existingBaseTxId = null;
            let existingIsNew = false;
            const conflictOv = stagedOverlay.get(conflictingStorageKey);
            if (conflictOv && conflictOv.type === 'put') {
                existingRow = conflictOv.row;
                existingBaseRow = conflictOv.baseRow;
                existingBaseTxId = conflictOv.baseTxId;
                existingIsNew = conflictOv.isNew;
            } else {
                // eslint-disable-next-line no-await-in-loop
                const committedExisting = await lsm.getVersionedWithMeta(conflictingStorageKey, Infinity);
                if (committedExisting === null) {
                    continue;
                }
                if (isSnapshotIsolation && committedExisting.txId > readTs) {
                    throw new ValidationError('could not serialize access due to concurrent update', '40001');
                }
                if (tx?.isolationLevel === 'serializable' && tx.ssiRegistered && ssiManager) {
                    ssiManager.recordReadKey(tx.txId, conflictingStorageKey);
                }
                existingRow = fromStorageRow(committedExisting.value);
                existingBaseRow = existingRow;
                existingBaseTxId = committedExisting.txId;
                existingIsNew = false;
            }

            const existingEncodedPk = conflictingStorageKey.split(':').slice(2).join(':');
            const evalRow = {
                [effectiveAlias]: existingRow,
                [`${schemaName}.${tableName}`]: existingRow,
                excluded: proposedRow
            };

            if (onConflict.where) {
                // eslint-disable-next-line no-await-in-loop
                const matched = await evaluateExpressionAsync(
                    tables, onConflict.where, evalRow, conflictEvalColumns, [], null, subqueryExecutor, false, session, params
                );
                if (!matched) {
                    continue;
                }
            }

            const updatedRow = [...existingRow];
            let pkWasUpdated = false;
            for (const upd of onConflict.updates) {
                let rawValue;
                if (upd.value.type === 'BoundDefault' || upd.value.type === 'DEFAULT') {
                    // eslint-disable-next-line no-await-in-loop
                    rawValue = await evaluateInsertDefault(table, table.columns[upd.columnIndex], schemaName, catalog, tables, searchPath, session);
                } else {
                    // eslint-disable-next-line no-await-in-loop
                    rawValue = await evaluateExpressionAsync(
                        tables, upd.value, evalRow, conflictEvalColumns, [], null, subqueryExecutor, false, session, params
                    );
                }

                let castValue;
                try {
                    castValue = validateAndCastValue(rawValue, table.columns[upd.columnIndex], session, { schemaName, tableName });
                } catch (err) {
                    throw new ValidationError(err.message, err.sqlState, err);
                }
                updatedRow[upd.columnIndex] = castValue;
                if (pkColIndexSet.has(upd.columnIndex) && compareValues(existingRow[upd.columnIndex], castValue) !== 0) {
                    pkWasUpdated = true;
                }
            }

            for (let i = 0; i < table.columns.length; i++) {
                const colDef = table.columns[i];
                if ((colDef.notNull || colDef.primaryKey) && (updatedRow[i] === null || updatedRow[i] === undefined)) {
                    throw new ValidationError(
                        `NULL value not allowed for column ${colDef.name}`,
                        '23502',
                        { schemaName, tableName, columnName: colDef.name }
                    );
                }
            }

            enforceCheckConstraints(table, updatedRow, tables, session, catalog);

            let newEncodedPk = existingEncodedPk;
            let newStorageKey = conflictingStorageKey;
            if (pkWasUpdated && hasPk) {
                const newPkValues = [];
                for (let i = 0; i < pkColIndices.length; i++) {
                    const pkValue = updatedRow[pkColIndices[i]];
                    if (pkValue === null || pkValue === undefined) {
                        throw new ValidationError(
                            `NULL value not allowed for primary key column ${pkColNames[i]}`,
                            '23502',
                            { schemaName, tableName, columnName: pkColNames[i] }
                        );
                    }
                    newPkValues.push(pkValue);
                }
                newEncodedPk = encodeCompositePrimaryKey(newPkValues, pkColDefs);
                newStorageKey = buildRowKey(tableName, newEncodedPk, schemaName);
            }

            if (newStorageKey !== conflictingStorageKey) {
                if (canAcquireLocks && lockManager && lockTxId !== null && !lockManager.hasLock(lockTxId, newStorageKey)) {
                    // eslint-disable-next-line no-await-in-loop
                    await lockManager.acquire(lockTxId, newStorageKey, 'EXCLUSIVE', { timeoutMs: lockTimeoutMs, signal });
                }

                const pkConstraintName = table.primaryKeyConstraintName || `${tableName}_pkey`;
                const targetOv = stagedOverlay.get(newStorageKey);
                if (targetOv && targetOv.type === 'put') {
                    throw new ValidationError(
                        `Duplicate key value violates unique constraint on ${pkLabel}`,
                        '23505',
                        { schemaName, tableName, constraintName: pkConstraintName }
                    );
                }
                if (!targetOv) {
                    // eslint-disable-next-line no-await-in-loop
                    const existingDest = await lsm.getVersionedWithMeta(newStorageKey, constraintReadTs);
                    if (existingDest !== null) {
                        throw new ValidationError(
                            `Duplicate key value violates unique constraint on ${pkLabel}`,
                            '23505',
                            { schemaName, tableName, constraintName: pkConstraintName }
                        );
                    }
                }

                if (existingIsNew) {
                    stagedOverlay.delete(conflictingStorageKey);
                } else {
                    stagedOverlay.set(conflictingStorageKey, {
                        type: 'del',
                        schemaName,
                        tableName,
                        encodedPk: existingEncodedPk,
                        row: null,
                        baseRow: existingBaseRow,
                        baseTxId: existingBaseTxId,
                        isNew: false
                    });
                }

                if (targetOv && targetOv.type === 'del') {
                    stagedOverlay.set(newStorageKey, {
                        type: 'put',
                        schemaName,
                        tableName,
                        encodedPk: newEncodedPk,
                        row: updatedRow,
                        baseRow: targetOv.baseRow,
                        baseTxId: targetOv.baseTxId,
                        isNew: false
                    });
                } else {
                    stagedOverlay.set(newStorageKey, {
                        type: 'put',
                        schemaName,
                        tableName,
                        encodedPk: newEncodedPk,
                        row: updatedRow,
                        baseRow: null,
                        baseTxId: null,
                        isNew: true
                    });
                }
            } else {
                stagedOverlay.set(conflictingStorageKey, {
                    type: 'put',
                    schemaName,
                    tableName,
                    encodedPk: existingEncodedPk,
                    row: updatedRow,
                    baseRow: existingBaseRow,
                    baseTxId: existingBaseTxId,
                    isNew: existingIsNew
                });
            }

            if (uncommittedPkMap && hasPk) {
                const oldEncodedLogicalPk = encodeCompositePrimaryKey(
                    pkColIndices.map(i => existingRow[i]),
                    pkColDefs
                );
                const newEncodedLogicalPk = encodeCompositePrimaryKey(
                    pkColIndices.map(i => updatedRow[i]),
                    pkColDefs
                );
                if (oldEncodedLogicalPk !== newEncodedLogicalPk) {
                    uncommittedPkMap.delete(oldEncodedLogicalPk);
                }
                uncommittedPkMap.set(newEncodedLogicalPk, { storageKey: newStorageKey, row: updatedRow });
            }

            // Re-validate all secondary UNIQUE constraints against the post-update row
            const postState = collectOverlayTableState(stagedOverlay);
            const otherLiveRows = postState.overlayAddedRows.filter(r => r.encodedPk !== newEncodedPk);
            // eslint-disable-next-line no-await-in-loop
            const postUniqueViolation = await indexManager.checkUniqueConstraints(
                updatedRow, table, tableName, newEncodedPk, schemaName,
                {
                    readTs: constraintReadTs,
                    overlayExcludedPKs: postState.overlayExcludedPKs,
                    overlayAddedRows: otherLiveRows,
                    excludedIndexNames
                }
            );
            if (postUniqueViolation.violated) {
                throw new ValidationError(
                    `Duplicate key value violates unique constraint on index ${postUniqueViolation.indexName}`,
                    '23505',
                    { schemaName, tableName, constraintName: postUniqueViolation.indexName }
                );
            }
            if (hasOverlayDdl) {
                // eslint-disable-next-line no-await-in-loop
                await checkOverlayUniqueConstraints({
                    row: updatedRow,
                    table,
                    schemaName,
                    tableName,
                    excludeEncodedPk: newEncodedPk,
                    catalogOverlay: tx.catalogOverlay,
                    lsm,
                    readTs: constraintReadTs,
                    txWriteOverlay: stagedOverlay,
                    additionalRows: otherLiveRows
                });
            }

            if (Array.isArray(table.foreignKeys) && table.foreignKeys.length > 0) {
                // eslint-disable-next-line no-await-in-loop
                await ForeignKeyManager.validateChildRow({
                    childTable: table,
                    childSchema: schemaName,
                    childRow: updatedRow,
                    catalog,
                    lsm,
                    indexManager,
                    readTs: constraintReadTs,
                    overlay: stagedOverlay,
                    ssiManager,
                    ssiTxId,
                    tx
                });
            }

            if (hasParentRefs) {
                // eslint-disable-next-line no-await-in-loop
                await ForeignKeyManager.applyParentUpdates({
                    parentTable: table,
                    parentSchema: schemaName,
                    updatedParentRows: [{ row: existingRow, newRow: updatedRow }],
                    stagedOverlay,
                    catalog,
                    lsm,
                    indexManager,
                    lockManager: tx ? lockManager : null,
                    lockTxId: tx ? lockTxId : null,
                    timeoutMs: lockTimeoutMs,
                    readTs: constraintReadTs,
                    tx,
                    signal
                });
            }

            affectedTargetKeys.add(conflictingStorageKey);
            affectedTargetKeys.add(newStorageKey);
            affectedRows.push(updatedRow);
            updatedCount++;
        }

        return { affectedRows, insertedCount, updatedCount };
    };

    const collectPreLockKeys = async (baseOverlay, readTs) => {
        const lockKeys = new Set();
        if (hasPk) {
            for (const row of rows) {
                const { storageKey } = computeProposedPk(row);
                lockKeys.add(storageKey);
            }
        }
        if (onConflict.action === 'DO_UPDATE' && (arbiterIndexSet === null || arbiterIndexSet.size > 0)) {
            const { overlayExcludedPKs, overlayAddedRows } = baseOverlay
                ? collectOverlayTableState(baseOverlay)
                : { overlayExcludedPKs: null, overlayAddedRows: null };
            for (const row of rows) {
                // eslint-disable-next-line no-await-in-loop
                const hit = await indexManager.checkUniqueConstraints(
                    row, table, tableName, null, schemaName,
                    { readTs, overlayExcludedPKs, overlayAddedRows, onlyIndexNames: arbiterIndexSet }
                );
                if (hit.violated) {
                    lockKeys.add(buildRowKey(tableName, hit.conflictingPK, schemaName));
                }
            }
        }
        return [...lockKeys].sort();
    };

    if (session && session.transaction) {
        return await withStatementSnapshot(txManager, session, async (readTs) => {
            const tx = session.transaction;
            const isolationLevel = tx.isolationLevel || 'read committed';
            const isSnapshotIsolation = isolationLevel === 'repeatable read' || isolationLevel === 'serializable';
            const constraintReadTs = isSnapshotIsolation ? readTs : Infinity;
            const stagedOverlay = new Map(tx.writeOverlay);
            const excludedIndexNames = getSupersededIndexNames(tx.catalogOverlay);
            const hasOverlayDdl = hasCatalogOverlay(tx);

            let uncommittedPkMap = null;
            if (hasPk && table.hasUncommittedPk) {
                uncommittedPkMap = new Map();
                const visibleRows = await collectVisibleTableRows({
                    lsm,
                    schemaName,
                    tableName,
                    readTs: isSnapshotIsolation ? readTs : Infinity,
                    overlay: stagedOverlay
                });
                for (const vr of visibleRows) {
                    const pkVals = pkColIndices.map(i => vr.row[i]);
                    const logicalPk = encodeCompositePrimaryKey(pkVals, pkColDefs);
                    uncommittedPkMap.set(logicalPk, { storageKey: vr.key, row: vr.row });
                }
            }

            const sortedLockKeys = await collectPreLockKeys(stagedOverlay, constraintReadTs);
            for (const lockKey of sortedLockKeys) {
                // eslint-disable-next-line no-await-in-loop
                await lockManager.acquire(tx.txId, lockKey, 'EXCLUSIVE', { timeoutMs: lockTimeoutMs, signal });
            }

            const result = await processUpsertBatch({
                stagedOverlay,
                readTs,
                constraintReadTs,
                isSnapshotIsolation,
                hasOverlayDdl,
                excludedIndexNames,
                tx,
                lockTxId: tx.txId,
                canAcquireLocks: true,
                uncommittedPkMap
            });

            tx.writeOverlay = stagedOverlay;
            return result;
        });
    }

    const ownsEphemeralLock = !session?._ephemeralTxId;
    const ephemeralTxId = session?._ephemeralTxId ?? txManager.allocateEphemeralTxId();
    try {
        const sortedLockKeys = await collectPreLockKeys(null, Infinity);
        for (const lockKey of sortedLockKeys) {
            // eslint-disable-next-line no-await-in-loop
            await lockManager.acquire(ephemeralTxId, lockKey, 'EXCLUSIVE', { timeoutMs: lockTimeoutMs, signal });
        }

        if (typeof unifiedWal.waitForWriteCapacity === 'function') {
            await unifiedWal.waitForWriteCapacity(collectTargetLsmNames(catalog, [{ schemaName, tableName }]));
        }

        const commitResult = await commitMutex.runExclusive(async () => {
            const stagedOverlay = new Map();
            const batchOutcome = await processUpsertBatch({
                stagedOverlay,
                readTs: Infinity,
                constraintReadTs: Infinity,
                isSnapshotIsolation: false,
                hasOverlayDdl: false,
                excludedIndexNames: new Set(),
                tx: null,
                lockTxId: null,
                canAcquireLocks: false
            });

            if (stagedOverlay.size === 0) {
                return { empty: true, ...batchOutcome };
            }

            const commitTs = await txManager.allocateCommitTs();
            const primaryDeletes = [];
            const primaryPuts = [];
            const indexDeletes = new Map();
            const indexPuts = new Map();
            const statDeltas = new Map();

            const pushGrouped = (groupedMap) => {
                for (const [indexKey, entries] of groupedMap) {
                    for (const idxEntry of entries) {
                        const isDel = idxEntry.type === 'del' || idxEntry.value?._mvccDel === true;
                        const bucket = isDel ? indexDeletes : indexPuts;
                        if (!bucket.has(indexKey)) bucket.set(indexKey, []);
                        bucket.get(indexKey).push(idxEntry);
                    }
                }
            };

            for (const [key, entry] of stagedOverlay.entries()) {
                const entryQualified = `${entry.schemaName}.${entry.tableName}`;
                const entryTable = catalog.resolveTable(entry.schemaName, entry.tableName);
                const versionedKey = encodeVersionedKey(key, commitTs);

                if (entry.type === 'put') {
                    primaryPuts.push({ type: 'put', key: versionedKey, value: toStorageRow(entry.row) });
                    if (entry.isNew) {
                        statDeltas.set(entryQualified, (statDeltas.get(entryQualified) ?? 0) + 1);
                        if (entryTable && indexManager) {
                            pushGrouped(indexManager.buildInsertEntriesGrouped(
                                entry.row, entry.encodedPk, entryTable, entry.tableName, entry.schemaName, commitTs
                            ));
                        }
                    } else if (entryTable && indexManager) {
                        pushGrouped(indexManager.buildUpdateEntriesGrouped(
                            entry.baseRow, entry.row, entry.encodedPk, entry.encodedPk,
                            entryTable, entry.tableName, entry.schemaName, commitTs
                        ));
                    }
                } else {
                    primaryDeletes.push({ type: 'put', key: versionedKey, value: MVCC_TOMBSTONE });
                    statDeltas.set(entryQualified, (statDeltas.get(entryQualified) ?? 0) - 1);
                    if (entryTable && indexManager) {
                        pushGrouped(indexManager.buildDeleteEntriesGrouped(
                            entry.baseRow, entry.encodedPk, entryTable, entry.tableName, entry.schemaName, commitTs
                        ));
                    }
                }
            }

            // Place tombstones before puts so PK swaps cleanly replace old versions
            const lsmBatches = new Map();
            const primaryEntries = [...primaryDeletes, ...primaryPuts];
            if (primaryEntries.length > 0) {
                lsmBatches.set('primary', primaryEntries);
            }
            const allIndexNames = new Set([...indexDeletes.keys(), ...indexPuts.keys()]);
            for (const indexKey of allIndexNames) {
                const merged = [
                    ...(indexDeletes.get(indexKey) || []),
                    ...(indexPuts.get(indexKey) || [])
                ];
                if (merged.length > 0) {
                    lsmBatches.set(indexKey, merged);
                }
            }

            txManager.registerPendingCommit(commitTs);
            try {
                const { durabilityPromise } = await unifiedWal.stageMultiLSMBatch(lsmBatches, {
                    syncCommitMode: gucs.getOrNull('synchronous_commit'),
                    skipBackpressureWait: true
                });

                return { empty: false, durabilityPromise, commitTs, statDeltas, ...batchOutcome };
            } catch (err) {
                txManager.abortPendingCommit(commitTs);
                await txManager.persistAbortedCommits().catch(() => {});
                throw err;
            }
        });

        if (!commitResult.empty) {
            try {
                await commitResult.durabilityPromise;
            } catch (err) {
                txManager.abortPendingCommit(commitResult.commitTs);
                await txManager.persistAbortedCommits().catch(() => {});
                throw err;
            }
            txManager.publishCommitTs(commitResult.commitTs);
            for (const [qualifiedName, delta] of commitResult.statDeltas) {
                if (delta !== 0) {
                    catalog.updateStats(qualifiedName, delta);
                }
            }
        }

        return {
            affectedRows: commitResult.affectedRows,
            insertedCount: commitResult.insertedCount,
            updatedCount: commitResult.updatedCount
        };
    } finally {
        if (ownsEphemeralLock) {
            lockManager.releaseAll(ephemeralTxId);
        }
    }
}

/**
 * Collects column metadata synchronously from a bound FROM tree (`BoundTable` / `BoundJoin`)
 * without touching storage, used by `describeSql` to compute output field descriptors.
 * @param {Object|null} fromNode - Bound FROM AST node
 * @returns {Array<Object>} Column metadata objects matching `processFromClause` shape
 */
function collectBoundFromColumns(fromNode) {
    if (!fromNode) return [];
    if (fromNode.type === 'BoundTable') {
        const schemaName = fromNode.schema || fromNode.tableDescriptor?.schema || 'public';
        const tableName = fromNode.table;
        const tableAlias = fromNode.alias || tableName;
        return (fromNode.tableDescriptor?.columns || []).map(col => ({
            ...col,
            schemaName,
            tableName,
            tableAlias
        }));
    }
    if (fromNode.type === 'BoundDerivedTable' || fromNode.type === 'BoundTableFunction') {
        const tableName = fromNode.alias;
        const schemaName = fromNode.type === 'BoundTableFunction' ? '__func__' : '__derived__';
        return (fromNode.tableDescriptor?.columns || []).map(col => ({
            ...col,
            schemaName,
            tableName,
            tableAlias: tableName
        }));
    }
    if (fromNode.type === 'BoundJoin') {
        return [
            ...collectBoundFromColumns(fromNode.left),
            ...collectBoundFromColumns(fromNode.right)
        ];
    }
    return [];
}

/**
 * Builds column metadata descriptors for a bound SELECT or RETURNING projection list.
 * @param {Array<Object>} selectList - Bound projection entries
 * @param {Array<Object>} fromColumns - Column descriptors in scope
 * @param {Object|null} fromClause - Bound FROM node (null for FROM-less SELECT)
 * @param {import('../catalog/Catalog.js').Catalog} catalog - Database catalog
 * @param {Map} tables - Table metadata map
 * @returns {Array<{ name: string, dataType: string, tableOid: number, columnAttrNum: number }>}
 */
function describeProjectionList(selectList, fromColumns, fromClause, catalog, tables) {
    return selectList.map(se => {
        const inner = se.boundExpression || se.expression;
        const name = resolveSelectColumnName(se, Boolean(fromClause));

        let dataType = 'TEXT';
        try {
            const resolvedType = getExpressionDataType(inner, fromColumns, fromClause, selectList, tables);
            if (resolvedType && resolvedType !== 'UNKNOWN' && resolvedType !== 'unknown' && resolvedType !== 'NULL' && resolvedType !== 'ANY') {
                dataType = resolvedType;
            }
        } catch {
            dataType = 'TEXT';
        }

        let tableOid = 0;
        let columnAttrNum = 0;
        if (inner && inner.type === 'BoundColumn' && fromColumns.length > 0) {
            const colMeta = fromColumns.find(c =>
                c.name.toLowerCase() === inner.column.toLowerCase() &&
                (!inner.table || c.tableAlias === inner.table || c.tableName === inner.table) &&
                (!inner.schema || c.schemaName === inner.schema)
            );
            if (colMeta && colMeta.tableName) {
                const schemaName = colMeta.schemaName || 'public';
                const tableDesc = catalog.resolveTable(schemaName, colMeta.tableName);
                tableOid = tableDesc?.oid ?? 0;
                const attrIdx = tableDesc ? tableDesc.columns.findIndex(tc => tc.name === colMeta.name) : -1;
                columnAttrNum = attrIdx >= 0 ? attrIdx + 1 : 0;
            }
        }

        return { name: String(name), dataType, tableOid, columnAttrNum };
    });
}

/**
 * Analyzes and binds a parsed SQL AST without executing it, returning inferred `$1..$N`
 * parameter types and output column descriptors for PgWire Parse / Describe messages.
 * @param {Object} ast - Parsed SQL AST node
 * @param {Object|null} [session=null] - Session state (transaction, searchPath, gucs, currentDatabase)
 * @param {(string|null|undefined)[]} [paramTypes=[]] - Client-supplied SQL type names for $1..$N
 * @returns {{ inferredParamTypes: (string|null)[], resultColumns: Array<{ name: string, dataType: string, tableOid: number, columnAttrNum: number }>|null }}
 */
export function describeSql(ast, session = null, paramTypes = []) {
    const gucs = GucRegistry.ensureSession(session);
    const searchPath = session?.searchPath ?? gucs.getSearchPathArray();
    if (session && !session.currentDatabase) {
        session.currentDatabase = DEFAULT_DATABASE;
    }

    if (session?.transaction?.failed) {
        if (
            ast.type !== 'ROLLBACK_TRANSACTION' &&
            ast.type !== 'COMMIT_TRANSACTION' &&
            ast.type !== 'ROLLBACK_TO_SAVEPOINT_STATEMENT'
        ) {
            throw new ValidationError(
                'current transaction is aborted, commands ignored until end of transaction block',
                '25P02'
            );
        }
    }

    if (ast.type === 'SHOW_STATEMENT' && ast.target === 'DATABASES') {
        return {
            inferredParamTypes: [],
            resultColumns: [{ name: 'database_name', dataType: 'TEXT', tableOid: 0, columnAttrNum: 0 }]
        };
    }

    if ([
        'CREATE_DATABASE_STATEMENT',
        'ALTER_DATABASE_STATEMENT',
        'DROP_DATABASE_STATEMENT',
        'ALTER_SCHEMA_STATEMENT',
        'ALTER_VIEW_STATEMENT',
        'CREATE_ROLE_STATEMENT',
        'ALTER_ROLE_STATEMENT',
        'DROP_ROLE_STATEMENT',
        'GRANT_ROLE_STATEMENT',
        'REVOKE_ROLE_STATEMENT',
        'GRANT_PRIVILEGES_STATEMENT',
        'REVOKE_PRIVILEGES_STATEMENT',
        'SET_ROLE_STATEMENT',
        'RESET_ROLE_STATEMENT',
        'SET_SESSION_AUTHORIZATION_STATEMENT',
        'RESET_SESSION_AUTHORIZATION_STATEMENT',
        'RESET_STATEMENT',
        'DISCARD_STATEMENT',
        'PREPARE_STATEMENT',
        'DEALLOCATE_STATEMENT',
        'USE_DATABASE_STATEMENT',
        'CHECKPOINT_STATEMENT',
        'BACKUP_STATEMENT',
        'PROMOTE_STATEMENT',
        'TRUNCATE_STATEMENT',
        'COPY_STATEMENT',
        'LOCK_TABLE_STATEMENT'
    ].includes(ast.type)) {
        return { inferredParamTypes: [], resultColumns: null };
    }

    if (ast.type === 'EXECUTE_STATEMENT') {
        const entry = session?.preparedStatements?.get(ast.name);
        if (!entry) {
            throw new ValidationError(`prepared statement "${ast.name}" does not exist`, '26000');
        }
        const innerAst = entry.ast || (entry.sql ? parseSql(entry.sql) : null);
        if (!innerAst) {
            return { inferredParamTypes: [], resultColumns: null };
        }
        const innerTypes = entry.clientParamTypes || entry.inferredParamTypes || [];
        const innerDesc = describeSql(innerAst, session, innerTypes);
        return { inferredParamTypes: [], resultColumns: innerDesc.resultColumns };
    }

    const currentDbName = session?.currentDatabase || DEFAULT_DATABASE;
    const db = databaseManager.getDatabase(currentDbName);
    if (!db) {
        throw new ValidationError(`Database ${currentDbName} doesn't exist`, '3D000');
    }

    const { effectiveCatalog: catalog, effectiveTables: tables } = getEffectiveExecutionContext(db, session);
    const binder = new Binder(catalog, searchPath, paramTypes, session?.transaction?.viewOverlay || null);
    const boundNode = binder.bind(ast);
    const inferredParamTypes = binder.getInferredParamTypes();

    const makeTextCols = (names) => names.map(name => ({ name, dataType: 'TEXT', tableOid: 0, columnAttrNum: 0 }));

    if (boundNode?.type === 'BoundSelect') {
        const fromColumns = collectBoundFromColumns(boundNode.from);
        const resultColumns = describeProjectionList(boundNode.selectList, fromColumns, boundNode.from, catalog, tables);
        return { inferredParamTypes, resultColumns };
    }

    if (boundNode?.type === 'BoundSetOperation') {
        let leftmost = boundNode;
        while (leftmost && leftmost.type === 'BoundSetOperation') {
            leftmost = leftmost.left;
        }
        const fromColumns = leftmost ? collectBoundFromColumns(leftmost.from) : [];
        const selectList = leftmost ? leftmost.selectList : [];
        const resultColumns = describeProjectionList(selectList, fromColumns, leftmost?.from || null, catalog, tables);
        return { inferredParamTypes, resultColumns };
    }

    if (boundNode?.type === 'BoundInsert') {
        if (!boundNode.returning) {
            return { inferredParamTypes, resultColumns: null };
        }
        const schemaName = boundNode.schema ?? 'public';
        const table = boundNode.tableDescriptor || tables.get(`${schemaName}.${boundNode.table}`);
        const tableAlias = boundNode.alias || boundNode.table;
        const baseCols = (table?.columns || []).map(c => ({
            ...c, schemaName, tableName: boundNode.table, tableAlias
        }));
        const fromClause = { type: 'BoundTable', schema: schemaName, table: boundNode.table, alias: tableAlias };
        const resultColumns = describeProjectionList(boundNode.returning, baseCols, fromClause, catalog, tables);
        return { inferredParamTypes, resultColumns };
    }

    if (boundNode?.type === 'BoundUpdate') {
        if (!boundNode.returning) {
            return { inferredParamTypes, resultColumns: null };
        }
        const schemaName = boundNode.schema ?? 'public';
        const table = boundNode.tableDescriptor || tables.get(`${schemaName}.${boundNode.table}`);
        const baseCols = (table?.columns || []).map(c => ({
            ...c, schemaName, tableName: boundNode.table, tableAlias: boundNode.alias || boundNode.table
        }));
        const fromCols = boundNode.from ? [...baseCols, ...collectBoundFromColumns(boundNode.from)] : baseCols;
        const fromClause = boundNode.from || { type: 'BoundTable', schema: schemaName, table: boundNode.table, alias: boundNode.alias || boundNode.table };
        const resultColumns = describeProjectionList(boundNode.returning, fromCols, fromClause, catalog, tables);
        return { inferredParamTypes, resultColumns };
    }

    if (boundNode?.type === 'BoundDelete') {
        if (!boundNode.returning) {
            return { inferredParamTypes, resultColumns: null };
        }
        const schemaName = boundNode.schema ?? 'public';
        const table = boundNode.tableDescriptor || tables.get(`${schemaName}.${boundNode.table}`);
        const baseCols = (table?.columns || []).map(c => ({
            ...c, schemaName, tableName: boundNode.table, tableAlias: boundNode.alias || boundNode.table
        }));
        const usingCols = boundNode.using ? [...baseCols, ...collectBoundFromColumns(boundNode.using)] : baseCols;
        const fromClause = boundNode.using || { type: 'BoundTable', schema: schemaName, table: boundNode.table, alias: boundNode.alias || boundNode.table };
        const resultColumns = describeProjectionList(boundNode.returning, usingCols, fromClause, catalog, tables);
        return { inferredParamTypes, resultColumns };
    }

    if (boundNode?.type === 'EXPLAIN_STATEMENT' || ast.type === 'EXPLAIN_STATEMENT') {
        const innerBound = boundNode?.statement;
        if (!innerBound || !['BoundSelect', 'BoundSetOperation', 'BoundUpdate', 'BoundDelete'].includes(innerBound.type)) {
            throw new ValidationError('EXPLAIN currently only supports SELECT, UPDATE and DELETE statements', '0A000');
        }
        return { inferredParamTypes, resultColumns: makeTextCols(['QUERY PLAN']) };
    }

    if (ast.type === 'SHOW_STATEMENT') {
        switch (ast.target) {
            case 'SEARCH_PATH':
                return { inferredParamTypes, resultColumns: makeTextCols(['search_path']) };
            case 'SCHEMAS':
                return { inferredParamTypes, resultColumns: makeTextCols(['schema_name']) };
            case 'TABLES':
                return { inferredParamTypes, resultColumns: makeTextCols(['schema_name', 'table_name']) };
            case 'ALL':
                return { inferredParamTypes, resultColumns: makeTextCols(['name', 'setting', 'description']) };
            case 'GUC': {
                const def = gucs.getDefinition(ast.variable);
                return { inferredParamTypes, resultColumns: makeTextCols([def.name]) };
            }
            case 'COLUMNS': {
                const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
                if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                return {
                    inferredParamTypes,
                    resultColumns: [
                        { name: 'ordinal_position', dataType: 'INTEGER', tableOid: 0, columnAttrNum: 0 },
                        ...makeTextCols(['column_name', 'data_type', 'is_not_null', 'is_primary_key'])
                    ]
                };
            }
            case 'INDEXES': {
                if (ast.tableName) {
                    const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
                    if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                }
                return { inferredParamTypes, resultColumns: makeTextCols(['index_name', 'table_name', 'columns', 'is_unique']) };
            }
            case 'CONSTRAINTS': {
                if (ast.tableName) {
                    const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
                    if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                }
                return { inferredParamTypes, resultColumns: makeTextCols(['constraint_name', 'table_name', 'constraint_type', 'columns']) };
            }
            default:
                throw new ValidationError(`Unknown SHOW target: ${ast.target}`, '42601');
        }
    }

    if (ast.type === 'SHOW_TABLE_STATS_STATEMENT') {
        const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
        if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        return {
            inferredParamTypes,
            resultColumns: [{ name: 'row_count', dataType: 'INTEGER', tableOid: 0, columnAttrNum: 0 }]
        };
    }

    if (ast.type === 'SHOW_COLUMN_STATS_STATEMENT') {
        const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
        if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        return {
            inferredParamTypes,
            resultColumns: [
                { name: 'column_name', dataType: 'VARCHAR', tableOid: 0, columnAttrNum: 0 },
                { name: 'null_frac', dataType: 'NUMERIC', tableOid: 0, columnAttrNum: 0 },
                { name: 'n_distinct', dataType: 'INTEGER', tableOid: 0, columnAttrNum: 0 },
                { name: 'histogram_bounds', dataType: 'VARCHAR', tableOid: 0, columnAttrNum: 0 }
            ]
        };
    }

    if (ast.type === 'DESCRIBE_STATEMENT') {
        const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
        if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        return {
            inferredParamTypes,
            resultColumns: makeTextCols(['column_name', 'data_type', 'is_not_null', 'constraints', 'indexes'])
        };
    }

    return { inferredParamTypes, resultColumns: null };
}

/**
 * Parses and executes a bound SQL AST against the storage engine and catalog.
 * @param {Object} ast - Parsed SQL AST node
 * @param {Object|null} [session=null] - Session state (transaction, searchPath, gucs)
 * @param {Array<*>|null} [params=null] - Optional bound query parameters for $1..$N placeholders
 * @param {(string|null|undefined)[]} [paramTypes=[]] - Optional client-supplied SQL type names for $1..$N
 * @param {Array<string>} [paramTypes=[]] - Declared PostgreSQL parameter types
 * @param {{ returnObject?: boolean, streamCallbacks?: { onMeta: Function, onRow: Function } }|null} [execOptions=null] - Result delivery options
 * @returns {Promise<string|Object>} Null-terminated JSON response string or direct structured result object
 */
export default async (ast, session = null, params = null, paramTypes = [], execOptions = null) => {
    if (!ast) {
        return `{"status":"ok"}\0`;
    }
    const gucs = GucRegistry.ensureSession(session);
    const searchPath = session?.searchPath ?? gucs.getSearchPathArray();
    if (session && !session.currentDatabase) {
        session.currentDatabase = DEFAULT_DATABASE;
    }

    const activeEnv = getActiveEnv();
    if (session && typeof session === 'object') {
        session._env = activeEnv;
    }

    const sessionRegistry = getSessionRegistry();
    const metricsRegistry = getMetricsRegistry();
    const startedAt = activeEnv.clock.hrtimeMs();
    sessionRegistry.markQueryStart(session, execOptions?.rawSql || ast.type);

    // Once a transaction has failed, PostgreSQL rejects everything except COMMIT/ROLLBACK
    // and ROLLBACK TO SAVEPOINT until the client ends or recovers the transaction block.
    if (session?.transaction?.failed) {
        let failedBlockResult;
        try {
            if (ast.type === 'ROLLBACK_TRANSACTION') {
                rollbackTransactionState(session, gucs);
                metricsRegistry.recordTransaction('rollback');
                failedBlockResult = `{"status":"ok"}\0`;
            } else if (ast.type === 'ROLLBACK_TO_SAVEPOINT_STATEMENT') {
                rollbackToSavepoint(session, gucs, ast.name);
                failedBlockResult = `{"status":"ok"}\0`;
            } else if (ast.type === 'COMMIT_TRANSACTION') {
                rollbackTransactionState(session, gucs);
                metricsRegistry.recordTransaction('rollback');
                failedBlockResult = `{"status":"ok","command":"ROLLBACK"}\0`;
            } else {
                const abortedErr = new ValidationError(
                    'current transaction is aborted, commands ignored until end of transaction block'
                );
                abortedErr.sqlState = '25P02';
                throw abortedErr;
            }
            metricsRegistry.recordQuery(classifyAstCommand(ast.type), 'ok', (activeEnv.clock.hrtimeMs() - startedAt) / 1000);
            return failedBlockResult;
        } catch (err) {
            metricsRegistry.recordQuery(classifyAstCommand(ast.type), 'error', (activeEnv.clock.hrtimeMs() - startedAt) / 1000);
            throw err;
        } finally {
            sessionRegistry.markQueryEnd(session);
        }
    }

    let controller = null;
    let statementTimer = null;
    if (session) {
        const statementTimeoutMs = parseLockTimeoutMs(gucs.getOrNull('statement_timeout'));
        controller = new AbortController();
        session.activeQueryController = controller;
        session.activeQueryDeadline = statementTimeoutMs > 0 ? activeEnv.clock.now() + statementTimeoutMs : 0;
        if (statementTimeoutMs > 0) {
            statementTimer = activeEnv.clock.setTimeout(() => {
                if (!controller.signal.aborted) {
                    controller.abort(createStatementTimeoutError());
                }
            }, statementTimeoutMs);
            statementTimer.unref?.();
        }
    }

    let capturedError = null;
    let statementResult = null;
    try {
        statementResult = await executeStatement(ast, session, gucs, searchPath, params, paramTypes, execOptions);
        return statementResult;
    } catch (err) {
        capturedError = err;
        if (err?.sqlState && !err._metricsRecorded) {
            err._metricsRecorded = true;
            metricsRegistry.recordErrorSqlState(err.sqlState);
        }
        if (session?.transaction && ast.type !== 'COMMIT_TRANSACTION' && ast.type !== 'ROLLBACK_TRANSACTION') {
            if (session.trackFailedTransaction || (session.transaction.savepoints && session.transaction.savepoints.length > 0)) {
                markTransactionAborted(session.transaction);
            } else {
                // Legacy TCP JSON clients do not send ROLLBACK after an error, so auto-abort immediately
                rollbackTransactionState(session, gucs);
            }
        }
        throw err;
    } finally {
        if (statementTimer) {
            activeEnv.clock.clearTimeout(statementTimer);
        }
        if (session && session.activeQueryController === controller) {
            session.activeQueryController = null;
            session.activeQueryDeadline = 0;
        }
        // Release any autocommit statement-scoped transaction advisory locks acquired during this statement
        if (session && Array.isArray(session._statementAdvisoryTxIds) && session._statementAdvisoryTxIds.length > 0) {
            for (const { lockManager: lm, txId } of session._statementAdvisoryTxIds) {
                lm.releaseTransactionAdvisoryLocks(txId);
            }
            session._statementAdvisoryTxIds.length = 0;
        }
        const durationMs = activeEnv.clock.hrtimeMs() - startedAt;
        metricsRegistry.recordQuery(
            classifyAstCommand(ast.type),
            capturedError ? 'error' : 'ok',
            durationMs / 1000
        );
        const gucThreshold = parseLogMinDurationMs(gucs.getOrNull('log_min_duration_statement'));
        const thresholdMs = gucThreshold >= 0 ? gucThreshold : getDefaultMinDurationStatementMs();
        if (thresholdMs >= 0 && durationMs >= thresholdMs) {
            const rowCount = (statementResult && typeof statementResult === 'object')
                ? (statementResult.rowCount ?? statementResult.rows?.length ?? null)
                : null;
            logSlowQuery(getLogger(), {
                durationMs,
                thresholdMs,
                sql: execOptions?.rawSql || ast.type,
                user: getCurrentUser(session),
                database: session?.currentDatabase || DEFAULT_DATABASE,
                pid: session?.backendPid ?? null,
                rowCount,
                error: capturedError
            });
        }
        sessionRegistry.markQueryEnd(session);
    }
};

async function executeStatement(ast, session, gucs, searchPath, params = null, paramTypes = [], execOptions = null) {
    if (session && session.transaction && [
        'CREATE_DATABASE_STATEMENT',
        'ALTER_DATABASE_STATEMENT',
        'DROP_DATABASE_STATEMENT',
        'ALTER_VIEW_STATEMENT',
        'CREATE_ROLE_STATEMENT',
        'ALTER_ROLE_STATEMENT',
        'DROP_ROLE_STATEMENT',
        'GRANT_ROLE_STATEMENT',
        'REVOKE_ROLE_STATEMENT',
        'GRANT_PRIVILEGES_STATEMENT',
        'REVOKE_PRIVILEGES_STATEMENT',
        'USE_DATABASE_STATEMENT',
        'CHECKPOINT_STATEMENT',
        'BACKUP_STATEMENT',
        'PROMOTE_STATEMENT'
    ].includes(ast.type)) {
        const err = new ValidationError(`Cannot execute ${ast.type} inside a transaction`);
        err.sqlState = '25001';
        throw err;
    }

    if (databaseManager.isStandby()) {
        const READ_ONLY_STANDBY_ALLOWED_TYPES = new Set([
            'SELECT_STATEMENT',
            'SET_OPERATION',
            'EXPLAIN_STATEMENT',
            'SHOW_STATEMENT',
            'DESCRIBE_STATEMENT',
            'BEGIN_TRANSACTION',
            'COMMIT_TRANSACTION',
            'ROLLBACK_TRANSACTION',
            'SAVEPOINT_STATEMENT',
            'ROLLBACK_TO_SAVEPOINT_STATEMENT',
            'RELEASE_SAVEPOINT_STATEMENT',
            'USE_DATABASE_STATEMENT',
            'SET_STATEMENT',
            'RESET_STATEMENT',
            'DISCARD_STATEMENT',
            'PREPARE_STATEMENT',
            'DEALLOCATE_STATEMENT',
            'EXECUTE_STATEMENT',
            'SET_ROLE_STATEMENT',
            'RESET_ROLE_STATEMENT',
            'SET_SESSION_AUTHORIZATION_STATEMENT',
            'RESET_SESSION_AUTHORIZATION_STATEMENT',
            'PROMOTE_STATEMENT',
            'LOCK_TABLE_STATEMENT',
            'LISTEN_STATEMENT',
            'UNLISTEN_STATEMENT'
        ]);
        const blockedByStandby = !READ_ONLY_STANDBY_ALLOWED_TYPES.has(ast.type) ||
            (ast.type === 'COPY_STATEMENT' && ast.direction === 'FROM') ||
            (ast.type === 'LOCK_TABLE_STATEMENT' && ast.lockMode !== 'ACCESS SHARE' && ast.lockMode !== 'ROW SHARE') ||
            ((ast.type === 'SELECT_STATEMENT' || ast.type === 'SET_OPERATION') && Boolean(ast.forLock || ast.outerModifiers?.forLock)) ||
            (ast.type === 'EXPLAIN_STATEMENT' && ast.analyze && ast.statement && (
                !READ_ONLY_STANDBY_ALLOWED_TYPES.has(ast.statement.type) ||
                Boolean(ast.statement.forLock || ast.statement.outerModifiers?.forLock)
            ));
        if (blockedByStandby) {
            const cmdLabel = ast.type.replace(/_STATEMENT$/, '').replace(/_/g, ' ');
            throw new ValidationError(
                `cannot execute ${cmdLabel} in a read-only transaction`,
                '25006'
            );
        }
    }

    const currentUser = getCurrentUser(session);

    if (ast.type === 'CREATE_ROLE_STATEMENT') {
        assertCanCreateRole(databaseManager, currentUser, ast.options);
        await databaseManager.createRole(ast.roleName, ast.options);
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'ALTER_ROLE_STATEMENT') {
        const targetRole = databaseManager.getRole(ast.roleName);
        if (!targetRole) {
            throw new ValidationError(`Role "${ast.roleName}" does not exist`, '42704');
        }
        assertCanAlterRole(databaseManager, currentUser, ast.roleName, targetRole, ast.options);
        await databaseManager.alterRole(ast.roleName, ast.options);
        syncSessionRoleState(session, gucs, databaseManager);
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'DROP_ROLE_STATEMENT') {
        if (ast.roleName === currentUser || ast.roleName === getSessionUser(session)) {
            throw new ValidationError('current user cannot be dropped', '55006');
        }
        const targetRole = databaseManager.getRole(ast.roleName);
        assertCanDropRole(databaseManager, currentUser, ast.roleName, targetRole);
        await databaseManager.dropRole(ast.roleName, ast.ifExists);
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'GRANT_ROLE_STATEMENT') {
        assertCanGrantOrRevokeRole(databaseManager, currentUser, ast.roles);
        await databaseManager.grantRoles(ast.roles, ast.grantees);
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'REVOKE_ROLE_STATEMENT') {
        assertCanGrantOrRevokeRole(databaseManager, currentUser, ast.roles);
        await databaseManager.revokeRoles(ast.roles, ast.grantees);
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'CREATE_DATABASE_STATEMENT') {
        assertCanCreateDb(databaseManager, currentUser);
        const targetOwner = ast.owner || currentUser;
        if (
            targetOwner !== currentUser &&
            !isSuperuser(databaseManager, currentUser) &&
            !isMemberOf(databaseManager, currentUser, targetOwner)
        ) {
            throw new ValidationError(`must be member of role "${targetOwner}"`, '42501');
        }
        await databaseManager.createDatabase(ast.databaseName, ast.ifNotExists, {
            owner: targetOwner,
            tablespace: ast.tablespace
        });
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'ALTER_DATABASE_STATEMENT') {
        if (!databaseManager.hasDatabase(ast.databaseName)) {
            throw new ValidationError(`Database ${ast.databaseName} doesn't exist`, '3D000');
        }
        const dbMeta = databaseManager.getDatabaseMeta(ast.databaseName);
        assertObjectOwner(databaseManager, currentUser, dbMeta.owner, 'database', ast.databaseName);
        if (
            ast.owner !== undefined &&
            !isSuperuser(databaseManager, currentUser) &&
            !isMemberOf(databaseManager, currentUser, ast.owner)
        ) {
            throw new ValidationError(`must be member of role "${ast.owner}"`, '42501');
        }
        await databaseManager.alterDatabase(ast.databaseName, {
            ...(ast.owner !== undefined && { owner: ast.owner }),
            ...(ast.tablespace !== undefined && { tablespace: ast.tablespace })
        });
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'DROP_DATABASE_STATEMENT') {
        if (databaseManager.hasDatabase(ast.databaseName)) {
            const dbMeta = databaseManager.getDatabaseMeta(ast.databaseName);
            assertObjectOwner(databaseManager, currentUser, dbMeta.owner, 'database', ast.databaseName);
        }
        const currentDbName = session?.currentDatabase || DEFAULT_DATABASE;
        await databaseManager.dropDatabase(ast.databaseName, ast.ifExists, currentDbName, session);
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'USE_DATABASE_STATEMENT') {
        if (!databaseManager.hasDatabase(ast.databaseName)) {
            const err = new ValidationError(`Database ${ast.databaseName} doesn't exist`);
            err.sqlState = '3D000';
            throw err;
        }
        assertDatabasePrivilege(databaseManager, ast.databaseName, currentUser, 'CONNECT');
        if (session) {
            session.currentDatabase = ast.databaseName;
            gucs.reset('search_path');
            session.searchPath = gucs.getSearchPathArray();
        }
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'SHOW_STATEMENT' && ast.target === 'DATABASES') {
        return formatShowResult(SystemTables.getDatabasesList(databaseManager.listDatabases()));
    }

    const currentDbName = session?.currentDatabase || DEFAULT_DATABASE;
    const db = databaseManager.getDatabase(currentDbName);
    if (!db) {
        const err = new ValidationError(`Database ${currentDbName} doesn't exist`);
        err.sqlState = '3D000';
        throw err;
    }

    const {
        catalog, lsm, indexManager, unifiedWal, commitMutex,
        txManager, lockManager, ssiManager, planExecutor, deleteLsmKeysByRange
    } = db;
    const { effectiveCatalog, effectiveTables, effectiveLsm } = getEffectiveExecutionContext(db, session);

    if (ast.type === 'PREPARE_STATEMENT') {
        const preparedMap = ensureSessionPreparedStatements(session);
        if (preparedMap.has(ast.name)) {
            throw new ValidationError(`prepared statement "${ast.name}" already exists`, '42P05');
        }
        if (preparedMap.size >= MAX_PREPARED_STATEMENTS) {
            throw new ValidationError(`too many prepared statements (limit: ${MAX_PREPARED_STATEMENTS})`, '53200');
        }
        const desc = describeSql(ast.statement, session, ast.paramTypes || []);
        preparedMap.set(ast.name, {
            sql: ast.sql,
            ast: ast.statement,
            clientParamTypes: [...(ast.paramTypes || [])],
            inferredParamTypes: desc.inferredParamTypes,
            resultColumns: desc.resultColumns,
            isEmpty: false
        });
        return execOptions?.returnObject
            ? { status: 'ok', command: 'PREPARE' }
            : `{"status":"ok","command":"PREPARE"}\0`;
    }

    if (ast.type === 'DEALLOCATE_STATEMENT') {
        const preparedMap = ensureSessionPreparedStatements(session);
        if (ast.all) {
            preparedMap.clear();
            return execOptions?.returnObject
                ? { status: 'ok', command: 'DEALLOCATE ALL' }
                : `{"status":"ok","command":"DEALLOCATE ALL"}\0`;
        }
        if (!preparedMap.has(ast.name)) {
            throw new ValidationError(`prepared statement "${ast.name}" does not exist`, '26000');
        }
        preparedMap.delete(ast.name);
        return execOptions?.returnObject
            ? { status: 'ok', command: 'DEALLOCATE' }
            : `{"status":"ok","command":"DEALLOCATE"}\0`;
    }

    if (ast.type === 'EXECUTE_STATEMENT') {
        const preparedMap = ensureSessionPreparedStatements(session);
        const entry = preparedMap.get(ast.name);
        if (!entry) {
            throw new ValidationError(`prepared statement "${ast.name}" does not exist`, '26000');
        }
        const innerAst = entry.ast || (entry.sql ? parseSql(entry.sql) : null);
        if (!innerAst) {
            return execOptions?.returnObject ? [] : `{"status":"ok"}\0`;
        }

        const clientTypes = Array.isArray(entry.clientParamTypes) ? entry.clientParamTypes : [];
        const inferredTypes = Array.isArray(entry.inferredParamTypes) ? entry.inferredParamTypes : [];
        const expectedCount = Math.max(
            clientTypes.length,
            inferredTypes.length,
            Array.isArray(entry.paramOids) ? entry.paramOids.length : 0
        );
        const argExprs = Array.isArray(ast.arguments) ? ast.arguments : [];
        if (argExprs.length !== expectedCount) {
            throw new ValidationError(
                `wrong number of parameters for prepared statement "${ast.name}": expected ${expectedCount}, got ${argExprs.length}`,
                '42601'
            );
        }

        const argBinder = new Binder(
            effectiveCatalog,
            searchPath,
            [],
            session?.transaction?.viewOverlay || null,
            { databaseManager, activeRole: currentUser }
        );
        const emptyCtx = new BindingContext(effectiveCatalog);
        const evalParams = [];
        const innerParamTypes = [];
        for (let i = 0; i < argExprs.length; i++) {
            const declaredType = clientTypes[i] || null;
            const inferredType = inferredTypes[i] || null;
            const targetType = declaredType || inferredType;
            const boundArg = argBinder.expressionBinder.bindExpression(argExprs[i], emptyCtx, null, targetType);
            // eslint-disable-next-line no-await-in-loop
            let val = await evaluateExpressionAsync(
                effectiveTables,
                boundArg,
                {},
                [],
                [],
                null,
                null,
                false,
                session,
                null
            );
            if (val !== null && val !== undefined && declaredType) {
                val = validateAndCastValue(val, { name: `$${i + 1}`, dataType: declaredType, notNull: false }, session);
            }
            const resolvedType = declaredType || (boundArg?.dataType && boundArg.dataType !== 'UNKNOWN' ? boundArg.dataType : inferredType);
            innerParamTypes.push(resolvedType || null);
            evalParams.push({
                value: val === undefined ? null : val,
                dataType: resolvedType || null,
                format: (val === null || val === undefined || typeof val === 'string') ? 0 : 1
            });
        }

        const innerExecOptions = execOptions
            ? { ...execOptions, rawSql: entry.sql || execOptions.rawSql }
            : null;
        const innerRes = await executeStatement(innerAst, session, gucs, searchPath, evalParams, innerParamTypes, innerExecOptions);
        if (innerRes && typeof innerRes === 'object' && !Array.isArray(innerRes) && !innerRes.command) {
            innerRes.command = resolvePreparedCommandTag(innerAst, innerRes);
        } else if (typeof innerRes === 'string' && innerRes.endsWith('\0')) {
            try {
                const parsed = JSON.parse(innerRes.slice(0, -1));
                if (parsed && typeof parsed === 'object' && !parsed.command) {
                    parsed.command = resolvePreparedCommandTag(innerAst, parsed);
                    return `${JSON.stringify(parsed)}\0`;
                }
            } catch {
                // Return raw response if non-JSON
            }
        }
        return innerRes;
    }

    // Phase 1: Semantic Analysis (Binding)
    const effectiveParamTypes = paramTypes.length > 0
        ? paramTypes
        : (Array.isArray(params)
            ? params.map(p => (isParameterDescriptor(p) && p.dataType ? p.dataType : null))
            : []);
    const binder = new Binder(
        effectiveCatalog,
        searchPath,
        effectiveParamTypes,
        session?.transaction?.viewOverlay || null,
        { databaseManager, activeRole: currentUser }
    );
    const boundNode = binder.bind(ast);
    const rebindAst = (targetAst = ast) => new Binder(
        effectiveCatalog,
        searchPath,
        effectiveParamTypes,
        session?.transaction?.viewOverlay || null,
        { databaseManager, activeRole: currentUser }
    ).bind(targetAst);

    if (ast.type === 'LOCK_TABLE_STATEMENT') {
        if (!session || !session.transaction) {
            throw new ValidationError('LOCK TABLE can only be used in transaction blocks', '25P01');
        }
        const seenTargets = new Set();
        const resolvedTargets = [];
        for (const t of ast.targets) {
            const resolved = resolveRelationWithSchema(effectiveCatalog, t.schemaName, t.tableName, searchPath, currentUser);
            if (!resolved) {
                throw new ValidationError(
                    `relation "${t.schemaName ? `${t.schemaName}.` : ''}${t.tableName}" does not exist`,
                    '42P01'
                );
            }
            if (resolved.kind !== 'TABLE' || resolved.descriptor.isVirtual) {
                throw new ValidationError(`"${t.tableName}" is not a table`, '42809');
            }
            if (ast.lockMode === 'ACCESS SHARE') {
                assertRelationPrivilege(databaseManager, resolved.descriptor, currentUser, 'SELECT');
            } else if (ast.lockMode === 'ROW SHARE') {
                const allowed = ['SELECT', 'UPDATE', 'DELETE', 'TRUNCATE'].some(p =>
                    hasRelationPrivilege(databaseManager, resolved.descriptor, currentUser, p)
                );
                if (!allowed) {
                    assertRelationPrivilege(databaseManager, resolved.descriptor, currentUser, 'SELECT');
                }
            } else {
                const allowed = ['UPDATE', 'DELETE', 'TRUNCATE'].some(p =>
                    hasRelationPrivilege(databaseManager, resolved.descriptor, currentUser, p)
                );
                if (!allowed) {
                    assertRelationPrivilege(databaseManager, resolved.descriptor, currentUser, 'UPDATE');
                }
            }
            const qualified = `${resolved.schema}.${resolved.descriptor.name}`;
            if (!seenTargets.has(qualified)) {
                seenTargets.add(qualified);
                resolvedTargets.push({ schemaName: resolved.schema, tableName: resolved.descriptor.name });
            }
        }
        const timeoutMs = parseLockTimeoutMs(gucs.getOrNull('lock_timeout'));
        const signal = session?.activeQueryController?.signal ?? null;
        for (const target of resolvedTargets) {
            // eslint-disable-next-line no-await-in-loop
            await lockManager.acquireTableLock(
                session.transaction.txId,
                target.schemaName,
                target.tableName,
                ast.lockMode,
                {
                    option: ast.nowait ? 'NOWAIT' : null,
                    timeoutMs,
                    signal
                }
            );
        }
        return `{"status":"ok","command":"LOCK TABLE"}\0`;
    } else if (ast.type === 'TRUNCATE_STATEMENT') {
        const resolveTruncateTargets = () => {
            const targetMap = new Map();
            const queue = [];

            for (const t of ast.targets) {
                const resolved = resolveRelationWithSchema(effectiveCatalog, t.schemaName, t.tableName, searchPath, currentUser);
                if (!resolved) {
                    throw new ValidationError(
                        `Table ${t.schemaName ? `${t.schemaName}.` : ''}${t.tableName} doesn't exist`,
                        '42P01'
                    );
                }
                if (resolved.kind !== 'TABLE') {
                    throw new ValidationError(`cannot truncate view "${t.tableName}"`, '42809');
                }
                assertWritableSchema(resolved.schema);
                assertRelationPrivilege(databaseManager, resolved.descriptor, currentUser, 'TRUNCATE');
                const qualified = `${resolved.schema}.${resolved.descriptor.name}`;
                if (!targetMap.has(qualified)) {
                    const entry = { schemaName: resolved.schema, tableName: resolved.descriptor.name, table: resolved.descriptor };
                    targetMap.set(qualified, entry);
                    queue.push(entry);
                }
            }

            // Verify or CASCADE-expand all referencing foreign key child tables transitively.
            while (queue.length > 0) {
                const curr = queue.shift();
                const dependents = ForeignKeyManager.findReferencingForeignKeys(
                    effectiveCatalog,
                    curr.schemaName,
                    curr.tableName,
                    { excludeSelf: true }
                );
                for (const dep of dependents) {
                    const depQualified = `${dep.childSchema}.${dep.childTable.name}`;
                    if (!targetMap.has(depQualified)) {
                        if (!ast.cascade) {
                            throw new ValidationError(
                                `cannot truncate a table referenced in a foreign key constraint (${dep.childTable.name})`,
                                '0A000'
                            );
                        }
                        assertWritableSchema(dep.childSchema);
                        assertRelationPrivilege(databaseManager, dep.childTable, currentUser, 'TRUNCATE');
                        const entry = { schemaName: dep.childSchema, tableName: dep.childTable.name, table: dep.childTable };
                        targetMap.set(depQualified, entry);
                        queue.push(entry);
                    }
                }
            }

            return [...targetMap.values()];
        };

        const initialTargets = resolveTruncateTargets();
        const initialLockRequests = initialTargets.map(t => ({
            schemaName: t.schemaName,
            tableName: t.tableName,
            mode: 'ACCESS EXCLUSIVE'
        }));

        const finalTargets = await withTableLocks({ lockManager, txManager, gucs, session }, initialLockRequests, async (waited) => {
            const targets = waited ? resolveTruncateTargets() : initialTargets;
            if (waited) {
                const lockedKeys = new Set(initialTargets.map(t => `${t.schemaName}.${t.tableName}`));
                const extraRequests = targets
                    .filter(t => !lockedKeys.has(`${t.schemaName}.${t.tableName}`))
                    .map(t => ({ schemaName: t.schemaName, tableName: t.tableName, mode: 'ACCESS EXCLUSIVE' }));
                if (extraRequests.length > 0) {
                    const extraTxId = session?.transaction?.txId ?? session?._ephemeralTxId;
                    const timeoutMs = parseLockTimeoutMs(gucs.getOrNull('lock_timeout'));
                    const signal = session?.activeQueryController?.signal ?? null;
                    for (const req of mergeTableLockRequests(extraRequests)) {
                        // eslint-disable-next-line no-await-in-loop
                        await lockManager.acquireTableLock(extraTxId, req.schemaName, req.tableName, req.mode, { timeoutMs, signal });
                    }
                }
            }

            if (session && session.transaction) {
                const lockTimeoutMs = parseLockTimeoutMs(gucs.getOrNull('lock_timeout'));
                const signal = session?.activeQueryController?.signal ?? null;
                await withStatementSnapshot(txManager, session, async (readTs) => {
                    const tx = session.transaction;
                    const stagedOverlay = new Map(tx.writeOverlay);
                    const toDelete = [];

                    for (const { schemaName, tableName } of targets) {
                        checkCancellation(session);
                        // eslint-disable-next-line no-await-in-loop
                        const rows = await collectVisibleTableRows({
                            lsm: effectiveLsm,
                            schemaName,
                            tableName,
                            readTs,
                            overlay: stagedOverlay,
                            session
                        });
                        for (const item of rows) {
                            toDelete.push({ ...item, schemaName, tableName });
                        }
                    }

                    toDelete.sort((a, b) => (a.key < b.key ? -1 : (a.key > b.key ? 1 : 0)));
                    let truncateIter = 0;
                    for (const item of toDelete) {
                        if ((++truncateIter & 0xff) === 0) {
                            // eslint-disable-next-line no-await-in-loop
                            await checkCancellationAndYield(session, truncateIter);
                        }
                        // eslint-disable-next-line no-await-in-loop
                        await lockManager.acquire(tx.txId, item.key, 'EXCLUSIVE', { timeoutMs: lockTimeoutMs, signal });
                        const prev = stagedOverlay.get(item.key);
                        if (prev && prev.isNew) {
                            stagedOverlay.delete(item.key);
                        } else if (prev) {
                            stagedOverlay.set(item.key, {
                                type: 'del',
                                schemaName: item.schemaName,
                                tableName: item.tableName,
                                encodedPk: item.encodedPk,
                                row: null,
                                baseRow: prev.baseRow,
                                baseTxId: prev.baseTxId,
                                isNew: false
                            });
                        } else {
                            stagedOverlay.set(item.key, {
                                type: 'del',
                                schemaName: item.schemaName,
                                tableName: item.tableName,
                                encodedPk: item.encodedPk,
                                row: null,
                                baseRow: item.row,
                                baseTxId: item.txId,
                                isNew: false
                            });
                        }
                    }

                    tx.writeOverlay = stagedOverlay;
                });
            } else {
                if (typeof unifiedWal.waitForWriteCapacity === 'function') {
                    await unifiedWal.waitForWriteCapacity(collectTargetLsmNames(catalog, targets));
                }
                const truncateCommit = await commitMutex.runExclusive(async () => {
                    const tableDeletes = [];
                    let totalRows = 0;

                    for (const { schemaName, tableName, table } of targets) {
                        checkCancellation(session);
                        // eslint-disable-next-line no-await-in-loop
                        const rows = await collectVisibleTableRows({
                            lsm,
                            schemaName,
                            tableName,
                            readTs: Infinity,
                            overlay: null,
                            session
                        });
                        if (rows.length > 0) {
                            totalRows += rows.length;
                            tableDeletes.push({ schemaName, tableName, table, rows });
                        }
                    }

                    if (totalRows > 0) {
                        const commitTs = await txManager.allocateCommitTs();
                        const primaryEntries = [];
                        const allIndexEntries = new Map();

                        let autoTruncIter = 0;
                        for (const { schemaName, tableName, table, rows } of tableDeletes) {
                            for (const item of rows) {
                                if ((++autoTruncIter & 0xff) === 0) {
                                    // eslint-disable-next-line no-await-in-loop
                                    await checkCancellationAndYield(session, autoTruncIter);
                                }
                                primaryEntries.push({
                                    type: 'put',
                                    key: encodeVersionedKey(item.key, commitTs),
                                    value: MVCC_TOMBSTONE
                                });
                                const idxGrouped = indexManager.buildDeleteEntriesGrouped(
                                    item.row,
                                    item.encodedPk,
                                    table,
                                    tableName,
                                    schemaName,
                                    commitTs
                                );
                                for (const [idxName, entries] of idxGrouped) {
                                    if (!allIndexEntries.has(idxName)) {
                                        allIndexEntries.set(idxName, []);
                                    }
                                    allIndexEntries.get(idxName).push(...entries);
                                }
                            }
                        }

                        const lsmBatches = new Map();
                        lsmBatches.set('primary', primaryEntries);
                        for (const [idxName, entries] of allIndexEntries) {
                            lsmBatches.set(idxName, entries);
                        }
                        txManager.registerPendingCommit(commitTs);
                        try {
                            const { durabilityPromise } = await unifiedWal.stageMultiLSMBatch(lsmBatches, {
                                syncCommitMode: gucs.getOrNull('synchronous_commit'),
                                skipBackpressureWait: true
                            });
                            return { durabilityPromise, commitTs, tableDeletes };
                        } catch (err) {
                            txManager.abortPendingCommit(commitTs);
                            await txManager.persistAbortedCommits().catch(() => {});
                            throw err;
                        }
                    }
                    return null;
                });

                if (truncateCommit) {
                    try {
                        await truncateCommit.durabilityPromise;
                    } catch (err) {
                        txManager.abortPendingCommit(truncateCommit.commitTs);
                        await txManager.persistAbortedCommits().catch(() => {});
                        throw err;
                    }
                    txManager.publishCommitTs(truncateCommit.commitTs);
                    for (const { schemaName, tableName, rows } of truncateCommit.tableDeletes) {
                        catalog.updateStats(`${schemaName}.${tableName}`, -rows.length);
                    }
                }
            }
            return targets;
        });

        if (ast.restartIdentity) {
            for (const { schemaName, tableName, table } of finalTargets) {
                for (const col of table.columns) {
                    if (col.isSerial || col.sequenceName) {
                        const seqKey = col.sequenceName || `${schemaName}.${tableName}_${col.name}_seq`;
                        // eslint-disable-next-line no-await-in-loop
                        await effectiveCatalog.setval(seqKey, 1n, false, searchPath);
                    }
                }
            }
        }

        if (planExecutor?.planCache) {
            for (const { schemaName, tableName } of finalTargets) {
                planExecutor.planCache.invalidateTable(`${schemaName}.${tableName}`);
            }
        }

        return `{"status":"ok","command":"TRUNCATE TABLE"}\0`;
    } else if (ast.type === 'COPY_STATEMENT') {
        if (ast.source === 'FILE') {
            throw new ValidationError(
                'COPY to or from server files is not supported; use STDIN or STDOUT',
                '0A000'
            );
        }
        const copyOptions = normalizeCopyOptions(ast.options || {});

        if (ast.direction === 'TO') {
            let columnNames;
            let columnTypes;
            let resultRows;

            if (ast.targetType === 'QUERY') {
                const initialBound = binder.bind(ast.query);
                const lockRequests = collectBoundTableLocks(initialBound);
                const selectRes = await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, (waited) => {
                    const innerBound = waited ? binder.bind(ast.query) : initialBound;
                    return withStatementSnapshot(txManager, session, (readTs) =>
                        planExecutor.executeSelect(innerBound, session, readTs, params, {
                            ...execOptions,
                            streamCallbacks: undefined,
                            returnObject: true
                        })
                    );
                });
                columnNames = selectRes.column_names || [];
                columnTypes = selectRes.column_types || columnNames.map(() => 'TEXT');
                resultRows = selectRes.rows || [];
            } else {
                const resolveCopyOutTable = () => {
                    const resolved = resolveRelationWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                    if (!resolved) {
                        throw new ValidationError(
                            `Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`,
                            '42P01'
                        );
                    }
                    if (resolved.kind !== 'TABLE') {
                        throw new ValidationError(`cannot copy from view "${ast.tableName}"`, '0A000');
                    }
                    assertRelationPrivilege(databaseManager, resolved.descriptor, currentUser, 'SELECT');
                    return resolved;
                };
                const initialResolved = resolveCopyOutTable();
                const lockRequests = [{ schemaName: initialResolved.schema, tableName: initialResolved.descriptor.name, mode: 'ACCESS SHARE' }];

                const outRes = await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async (waited) => {
                    const { schema: schemaName, descriptor: table } = waited ? resolveCopyOutTable() : initialResolved;

                    let colIndices;
                    if (Array.isArray(ast.columns) && ast.columns.length > 0) {
                        colIndices = [];
                        const seen = new Set();
                        for (const colName of ast.columns) {
                            const idx = table.columns.findIndex(c => c.name === colName);
                            if (idx === -1) {
                                throw new ValidationError(
                                    `column "${colName}" of relation "${table.name}" does not exist`,
                                    '42703'
                                );
                            }
                            if (seen.has(idx)) {
                                throw new ValidationError(`column "${colName}" specified more than once`, '42701');
                            }
                            seen.add(idx);
                            colIndices.push(idx);
                        }
                    } else {
                        colIndices = table.columns.map((_, i) => i);
                    }

                    const cols = colIndices.map(i => table.columns[i].name);
                    const types = colIndices.map(i => table.columns[i].dataType || 'TEXT');

                    const visibleEntries = await withStatementSnapshot(txManager, session, (readTs) =>
                        collectVisibleTableRows({
                            lsm: effectiveLsm,
                            schemaName,
                            tableName: table.name,
                            readTs,
                            overlay: session?.transaction?.writeOverlay || null
                        })
                    );
                    return {
                        columnNames: cols,
                        columnTypes: types,
                        resultRows: visibleEntries.map(entry => colIndices.map(i => entry.row[i]))
                    };
                });
                columnNames = outRes.columnNames;
                columnTypes = outRes.columnTypes;
                resultRows = outRes.resultRows;
            }

            const rowCount = resultRows.length;
            const command = `COPY ${rowCount}`;
            const copyCallbacks = execOptions?.copyCallbacks || null;

            if (copyCallbacks?.onCopyOutStart) {
                await copyCallbacks.onCopyOutStart(columnNames.length);
                let chunkBuf = copyOptions.header ? formatCopyHeader(columnNames, copyOptions) : '';
                const FLUSH_THRESHOLD = 16 * 1024;

                for (const row of resultRows) {
                    chunkBuf += formatCopyRow(row, columnTypes, copyOptions);
                    if (chunkBuf.length >= FLUSH_THRESHOLD) {
                        // eslint-disable-next-line no-await-in-loop
                        await copyCallbacks.onCopyOutData(Buffer.from(chunkBuf, 'utf8'));
                        chunkBuf = '';
                    }
                }
                if (chunkBuf.length > 0) {
                    await copyCallbacks.onCopyOutData(Buffer.from(chunkBuf, 'utf8'));
                }
                await copyCallbacks.onCopyOutEnd();
                return { status: 'ok', copyCompleted: true, command, rowCount };
            }

            let data = copyOptions.header ? formatCopyHeader(columnNames, copyOptions) : '';
            for (const row of resultRows) {
                data += formatCopyRow(row, columnTypes, copyOptions);
            }
            if (execOptions?.returnObject) {
                return { status: 'ok', command, rowCount, data };
            }
            return `${JSON.stringify({ status: 'ok', command, rowCount, data })}\0`;
        }

        // COPY ... FROM STDIN
        const resolveCopyInTable = () => {
            const resolved = resolveRelationWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
            if (!resolved) {
                throw new ValidationError(
                    `Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`,
                    '42P01'
                );
            }
            if (resolved.kind !== 'TABLE') {
                throw new ValidationError(`cannot copy to view "${ast.tableName}"`, '0A000');
            }
            assertWritableSchema(resolved.schema);
            assertRelationPrivilege(databaseManager, resolved.descriptor, currentUser, 'INSERT');
            return resolved;
        };
        const initialResolved = resolveCopyInTable();
        const lockRequests = [{ schemaName: initialResolved.schema, tableName: initialResolved.descriptor.name, mode: 'ROW EXCLUSIVE' }];

        const rowCount = await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async (waited) => {
            const { schema: schemaName, descriptor: table } = waited ? resolveCopyInTable() : initialResolved;

            let targetColIndices;
            if (Array.isArray(ast.columns) && ast.columns.length > 0) {
                targetColIndices = [];
                const seen = new Set();
                for (const colName of ast.columns) {
                    const idx = table.columns.findIndex(c => c.name === colName);
                    if (idx === -1) {
                        throw new ValidationError(
                            `column "${colName}" of relation "${table.name}" does not exist`,
                            '42703'
                        );
                    }
                    if (seen.has(idx)) {
                        throw new ValidationError(`column "${colName}" specified more than once`, '42701');
                    }
                    seen.add(idx);
                    targetColIndices.push(idx);
                }
            } else {
                targetColIndices = table.columns.map((_, i) => i);
            }

            const copyCallbacks = execOptions?.copyCallbacks || null;
            let chunkIterable = null;
            let finishDrain = null;

            if (copyCallbacks?.beginCopyIn) {
                const copyIn = copyCallbacks.beginCopyIn(targetColIndices.length);
                chunkIterable = copyIn.chunks;
                finishDrain = copyIn.finishDrain;
            } else if (execOptions?.copyInput !== undefined && execOptions?.copyInput !== null) {
                const buf = Buffer.isBuffer(execOptions.copyInput)
                    ? execOptions.copyInput
                    : Buffer.from(String(execOptions.copyInput), 'utf8');
                chunkIterable = [buf];
            } else {
                throw new ValidationError('COPY FROM STDIN requires a PgWire COPY stream', '0A000');
            }

            const COPY_IN_BATCH_SIZE = 500;
            const COPY_IN_AUTOCOMMIT_SPILL_THRESHOLD = 2000;
            const streamParser = new CopyStreamParser(copyOptions);
            const inTransaction = Boolean(session && session.transaction);
            const preCopyWriteOverlay = inTransaction ? cloneWriteOverlay(session.transaction.writeOverlay) : null;
            let batchRows = [];
            let totalRowCount = 0;
            let spillDir = null;
            let spillWriter = null;
            let spillFilePath = null;

            const insertArgs = {
                table,
                schemaName,
                tableName: table.name,
                catalog: effectiveCatalog,
                lsm: effectiveLsm,
                indexManager,
                unifiedWal,
                commitMutex,
                txManager,
                lockManager,
                ssiManager,
                gucs,
                session
            };

            const flushBatchIfNeeded = async (force = false) => {
                if (batchRows.length === 0) return;
                if (inTransaction) {
                    if (!force && batchRows.length < COPY_IN_BATCH_SIZE) return;
                    const toFlush = batchRows;
                    batchRows = [];
                    await insertValidatedRows({ ...insertArgs, rows: toFlush });
                    return;
                }
                // In autocommit, we cannot commit partial batches before CopyDone without violating
                // statement atomicity, so spill validated rows once the in-memory threshold is exceeded.
                if (!force && batchRows.length < COPY_IN_AUTOCOMMIT_SPILL_THRESHOLD) {
                    return;
                }
                if (force && !spillWriter) {
                    return;
                }
                if (!spillWriter) {
                    spillDir = await createSpillDir('copy');
                    spillFilePath = path.join(spillDir, 'rows.ndjson');
                    spillWriter = new SpillFileWriter(spillFilePath, {
                        budget: createSpillBudget({ gucs })
                    });
                }
                for (const r of batchRows) {
                    // eslint-disable-next-line no-await-in-loop
                    await spillWriter.writeRecord(toStorageRow(r));
                }
                batchRows = [];
            };

            const processDecodedRow = async (rawFields) => {
                if (rawFields.length !== targetColIndices.length) {
                    throw new ValidationError(
                        `missing or extra data in COPY input (expected ${targetColIndices.length} column(s), got ${rawFields.length})`,
                        '22P04'
                    );
                }

                const fullRow = new Array(table.columns.length).fill(undefined);
                for (let i = 0; i < targetColIndices.length; i++) {
                    const colIdx = targetColIndices[i];
                    const colDef = table.columns[colIdx];
                    fullRow[colIdx] = coerceCopyFieldValue(rawFields[i], colDef);
                }

                for (let colIdx = 0; colIdx < table.columns.length; colIdx++) {
                    if (fullRow[colIdx] === undefined) {
                        const colDef = table.columns[colIdx];
                        // eslint-disable-next-line no-await-in-loop
                        const defaultVal = await evaluateInsertDefault(table, colDef, schemaName, effectiveCatalog, effectiveTables, searchPath, session);
                        if (defaultVal === undefined) {
                            if (colDef.notNull || colDef.primaryKey) {
                                throw new ValidationError(
                                    `Missing value for NOT NULL column ${colDef.name}`,
                                    '23502',
                                    { schemaName, tableName: table.name, columnName: colDef.name }
                                );
                            }
                            fullRow[colIdx] = null;
                        } else {
                            fullRow[colIdx] = validateAndCastValue(defaultVal, colDef, session, { schemaName, tableName: table.name });
                        }
                    }
                }

                enforceCheckConstraints(table, fullRow, effectiveTables, session, effectiveCatalog);
                batchRows.push(fullRow);
                totalRowCount += 1;
                await flushBatchIfNeeded(false);
            };

            try {
                for await (const chunk of chunkIterable) {
                    checkCancellation(session);
                    if (streamParser.eofReached) {
                        // Drain remaining frames cleanly until client sends CopyDone ('c').
                        continue;
                    }
                    const batch = streamParser.push(chunk);
                    for (const rawFields of batch) {
                        // eslint-disable-next-line no-await-in-loop
                        await processDecodedRow(rawFields);
                    }
                }

                const trailingBatch = streamParser.finish();
                for (const rawFields of trailingBatch) {
                    // eslint-disable-next-line no-await-in-loop
                    await processDecodedRow(rawFields);
                }

                if (inTransaction) {
                    await flushBatchIfNeeded(true);
                } else if (spillWriter) {
                    await flushBatchIfNeeded(true);
                    await spillWriter.close();
                    spillWriter = null;
                    const allRows = [];
                    for await (const storedRow of readSpillRecords(spillFilePath)) {
                        allRows.push(fromStorageRow(storedRow));
                    }
                    if (allRows.length > 0) {
                        await insertValidatedRows({ ...insertArgs, rows: allRows });
                    }
                } else if (batchRows.length > 0) {
                    await insertValidatedRows({ ...insertArgs, rows: batchRows });
                }
            } catch (copyErr) {
                if (inTransaction && preCopyWriteOverlay && session?.transaction) {
                    session.transaction.writeOverlay = preCopyWriteOverlay;
                }
                throw copyErr;
            } finally {
                if (typeof finishDrain === 'function') {
                    finishDrain();
                }
                if (spillWriter) {
                    await spillWriter.close().catch(() => {});
                }
                if (spillDir) {
                    await getActiveEnv().fs.rm(spillDir, { recursive: true, force: true }).catch(() => {});
                }
            }

            return totalRowCount;
        });
        const command = `COPY ${rowCount}`;
        if (execOptions?.returnObject) {
            return { status: 'ok', copyCompleted: true, command, rowCount };
        }
        return `${JSON.stringify({ status: 'ok', copyCompleted: true, command, rowCount })}\0`;
    } else if (ast.type === 'BEGIN_TRANSACTION') {
        if (session && session.transaction) {
            throw new ValidationError('Transaction already in progress', '25001');
        }
        if (session) {
            const isolationLevel = gucs.get('default_transaction_isolation');
            const tx = txManager.beginTransaction(isolationLevel);
            tx.lockManager = lockManager;
            tx.ssiManager = ssiManager;
            tx.preTxGucs = gucs.snapshot();
            tx.preTxSessionUser = getSessionUser(session);
            tx.localSessionUser = undefined;
            tx.viewOverlay = new Map();
            tx.catalogOverlay = createEmptyCatalogOverlay();
            session.transaction = tx;
            getSessionRegistry().markTransactionStart(session);
            gucs.set('transaction_isolation', isolationLevel);
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'COMMIT_TRANSACTION') {
        if (!session || !session.transaction) {
            return `{"status":"ok","command":"COMMIT","notice":{"severity":"WARNING","code":"25P01","message":"there is no transaction in progress"}}\0`;
        }

        let txOutcome = null;
        try {
            if (typeof unifiedWal.waitForWriteCapacity === 'function' && session.transaction.writeOverlay?.size > 0) {
                const touchedTables = [];
                const seenTables = new Set();
                for (const entry of session.transaction.writeOverlay.values()) {
                    const qName = `${entry.schemaName}.${entry.tableName}`;
                    if (!seenTables.has(qName)) {
                        seenTables.add(qName);
                        touchedTables.push({ schemaName: entry.schemaName, tableName: entry.tableName });
                    }
                }
                await unifiedWal.waitForWriteCapacity(collectTargetLsmNames(catalog, touchedTables));
            }
            txOutcome = await commitMutex.runExclusive(async () => {
                const tx = session.transaction;
                const overlay = tx.writeOverlay;
                const hasOverlayWrites = Boolean(overlay && overlay.size > 0);
                const viewOverlay = tx.viewOverlay;
                const hasViewOverlayWrites = Boolean(viewOverlay && viewOverlay.size > 0);
                const catalogOverlay = tx.catalogOverlay;
                const hasCatalogOverlayWrites = hasCatalogOverlay(tx);
                const resolvedTables = new Map();

                // Step 1: Validate all uncommitted DDL operations sequentially against the latest
                // committed catalog BEFORE allocating any commitTs or writing WAL/MANIFEST.
                    const { postDdlCatalog, resolvedOpFks } = hasCatalogOverlayWrites
                        ? await validateCatalogOpsForCommit({
                            catalog,
                            catalogOverlay,
                            viewOverlay,
                            writeOverlay: overlay,
                            lsm,
                            searchPath,
                            readTs: txManager.lastCommittedTs
                        })
                        : { postDdlCatalog: catalog, resolvedOpFks: new Map() };
                const preViewCatalog = hasCatalogOverlayWrites
                    ? createTransactionalCatalogView(catalog, catalogOverlay, null)
                    : catalog;
                const commitHiddenTables = hasCatalogOverlayWrites ? getHiddenCommittedTables(catalogOverlay) : null;
                const effectiveCommitLsm = (commitHiddenTables && commitHiddenTables.size > 0)
                    ? createOverlayFilteredLsm(lsm, commitHiddenTables)
                    : lsm;
                const droppedCommittedIndexNames = getSupersededIndexNames(catalogOverlay);

                if (hasOverlayWrites) {
                    const tableTouchedPks = new Map();
                    const tableLiveRows = new Map();

                    for (const entry of overlay.values()) {
                        const qualifiedTable = `${entry.schemaName}.${entry.tableName}`;
                        if (!entry.isNew) {
                            if (!tableTouchedPks.has(qualifiedTable)) {
                                tableTouchedPks.set(qualifiedTable, new Set());
                            }
                            tableTouchedPks.get(qualifiedTable).add(entry.encodedPk);
                        }
                        if (entry.type === 'put') {
                            if (!tableLiveRows.has(qualifiedTable)) {
                                tableLiveRows.set(qualifiedTable, []);
                            }
                            tableLiveRows.get(qualifiedTable).push({ encodedPk: entry.encodedPk, row: entry.row });
                        }
                    }

                    // Step 2: First-committer-wins OCC validation and UNIQUE constraint verification
                    // against latest committed state BEFORE allocating a commitTs or mutating storage.
                    for (const [key, entry] of overlay.entries()) {
                        const qualifiedTable = `${entry.schemaName}.${entry.tableName}`;
                        let table = resolvedTables.get(qualifiedTable);
                        if (!table) {
                            table = postDdlCatalog.resolveTable(entry.schemaName, entry.tableName);
                            if (!table) {
                                throw new ValidationError(`Table ${entry.tableName} doesn't exist`, '42P01');
                            }
                            resolvedTables.set(qualifiedTable, table);
                        }

                        const ovTableEntry = catalogOverlay?.tables?.get(qualifiedTable);
                        const tableCreatedInTx = Boolean(ovTableEntry?.createdInTx);
                        const committedTableExists = Boolean(catalog.resolveTable(entry.schemaName, entry.tableName)) &&
                            !catalogOverlay?.droppedCommittedTables?.has(qualifiedTable) &&
                            !catalogOverlay?.rewrittenCommittedTables?.has(qualifiedTable);

                        if (entry.isNew) {
                            if (!tableCreatedInTx && committedTableExists && !table.hasUncommittedPk) {
                                // eslint-disable-next-line no-await-in-loop
                                const latest = await effectiveCommitLsm.getVersionedWithMeta(key, Infinity);
                                if (latest !== null) {
                                    const pkCols = table.getPrimaryKeyColumns();
                                    const pkLabel = pkCols.length > 0 ? pkCols.join(', ') : 'primary key';
                                    const pkConstraintName = table.primaryKeyConstraintName || `${entry.tableName}_pkey`;
                                    throw new ValidationError(
                                        `Duplicate key value violates unique constraint on ${pkLabel}`,
                                        '23505',
                                        { schemaName: entry.schemaName, tableName: entry.tableName, constraintName: pkConstraintName }
                                    );
                                }
                            }
                        } else {
                            const occKey = entry.baseKey || key;
                            // eslint-disable-next-line no-await-in-loop
                            const latest = await effectiveCommitLsm.getVersionedWithMeta(occKey, Infinity);
                            if (
                                latest === null ||
                                latest.txId !== entry.baseTxId ||
                                (entry.baseTxId === 0 && JSON.stringify(latest.value) !== JSON.stringify(toStorageRow(entry.baseRow)))
                            ) {
                                throw new ValidationError(
                                    'Serialization Error: could not serialize access due to concurrent update',
                                    '40001'
                                );
                            }
                        }

                        if (entry.type === 'put') {
                            const overlayExcludedPKs = tableTouchedPks.get(qualifiedTable) || null;
                            const overlayAddedRows = (tableLiveRows.get(qualifiedTable) || [])
                                .filter(r => r.encodedPk !== entry.encodedPk);
                            if (!tableCreatedInTx && committedTableExists) {
                                // eslint-disable-next-line no-await-in-loop
                                const uniqueViolation = await indexManager.checkUniqueConstraints(
                                    entry.row,
                                    table,
                                    entry.tableName,
                                    entry.encodedPk,
                                    entry.schemaName,
                                    {
                                        readTs: Infinity,
                                        overlayExcludedPKs,
                                        overlayAddedRows,
                                        excludedIndexNames: droppedCommittedIndexNames
                                    }
                                );
                                if (uniqueViolation.violated) {
                                    throw new ValidationError(
                                        `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                                        '23505',
                                        { schemaName: entry.schemaName, tableName: entry.tableName, constraintName: uniqueViolation.indexName }
                                    );
                                }
                            }
                            if (hasCatalogOverlayWrites) {
                                // eslint-disable-next-line no-await-in-loop
                                await checkOverlayUniqueConstraints({
                                    row: entry.row,
                                    table,
                                    schemaName: entry.schemaName,
                                    tableName: entry.tableName,
                                    excludeEncodedPk: entry.encodedPk,
                                    catalogOverlay,
                                    lsm: effectiveCommitLsm,
                                    readTs: Infinity,
                                    txWriteOverlay: overlay
                                });
                            }
                        }
                    }

                    // Re-validate referential integrity against latest committed state + post-DDL catalog
                    await ForeignKeyManager.validateCommitOverlay({
                        overlay,
                        catalog: postDdlCatalog,
                        lsm: effectiveCommitLsm,
                        indexManager
                    });
                }

                // Validate uncommitted view DDL against post-DDL catalog before WAL/MANIFEST writes
                if (hasViewOverlayWrites) {
                    for (const entry of viewOverlay.values()) {
                        const schema = preViewCatalog.getSchema(entry.schemaName);
                        if (!schema) {
                            throw new ValidationError(`Schema ${entry.schemaName} doesn't exist`, '3F000');
                        }
                        if (entry.op === 'create') {
                            if (schema.tables.has(entry.viewName)) {
                                throw new ValidationError(
                                    `Relation "${entry.viewName}" already exists as a table in schema ${entry.schemaName}`,
                                    entry.orReplace ? '42809' : '42P07'
                                );
                            }
                            const committedView = preViewCatalog.resolveView(entry.schemaName, entry.viewName);
                            if (entry.replacesDrop) {
                                if (!committedView && !entry.dropIfExists) {
                                    throw new ValidationError(`View ${entry.viewName} doesn't exist`, '42P01');
                                }
                            } else if (committedView && !entry.orReplace && !entry.ifNotExists) {
                                throw new ValidationError(`View ${entry.viewName} already exists in schema ${entry.schemaName}`, '42P07');
                            }
                        } else if (entry.op === 'drop') {
                            if (schema.tables.has(entry.viewName)) {
                                throw new ValidationError(`"${entry.viewName}" is not a view`, '42809');
                            }
                            const committedView = preViewCatalog.resolveView(entry.schemaName, entry.viewName);
                            if (!committedView && !entry.ifExists) {
                                throw new ValidationError(`View ${entry.viewName} doesn't exist`, '42P01');
                            }
                        }
                    }
                }

                // SSI dangerous-structure check BEFORE allocating commitTs or writing WAL/MANIFEST
                let ssiWriteSummary = null;
                let ssiValidatedEdges = null;
                const trackSsi = tx.isolationLevel === 'serializable' && tx.ssiRegistered && ssiManager;
                if (trackSsi) {
                    ssiWriteSummary = buildSsiWriteSummary(overlay, resolvedTables, catalog, indexManager);
                    const tentativeCommitTs = hasOverlayWrites
                        ? Math.max(txManager.lastCommittedTs, txManager.lastAllocatedTs) + 1
                        : txManager.lastCommittedTs;
                    ssiValidatedEdges = ssiManager.validateCommit(tx.txId, ssiWriteSummary, tentativeCommitTs);
                }

                const buildLsmBatches = (commitTs, migratedPkTables) => {
                    const primaryDeletes = [];
                    const primaryPuts = [];
                    const indexDeletes = new Map();
                    const indexPuts = new Map();
                    const statDeltas = new Map();

                    const pushGrouped = (groupedMap) => {
                        for (const [indexName, entries] of groupedMap) {
                            const qualifiedIdx = indexName.startsWith('idx:') ? indexName.slice(4) : indexName;
                            if (droppedCommittedIndexNames.has(qualifiedIdx) || droppedCommittedIndexNames.has(indexName)) {
                                continue;
                            }
                            for (const idxEntry of entries) {
                                const isDel = idxEntry.type === 'del' || idxEntry.value?._mvccDel === true;
                                const bucket = isDel ? indexDeletes : indexPuts;
                                if (!bucket.has(indexName)) bucket.set(indexName, []);
                                bucket.get(indexName).push(idxEntry);
                            }
                        }
                    };

                    for (const [key, entry] of overlay.entries()) {
                        const qualifiedTable = `${entry.schemaName}.${entry.tableName}`;
                        const table = postDdlCatalog.resolveTable(entry.schemaName, entry.tableName)
                            || resolvedTables.get(qualifiedTable)
                            || catalog.resolveTable(entry.schemaName, entry.tableName);
                        let writeKey = key;
                        let effectiveEncodedPk = entry.encodedPk;

                        // Re-target stale UUID storage keys on committed tables whose PK migrated
                        if (migratedPkTables.has(qualifiedTable) && !entry.isNew && entry.baseRow) {
                            const pkCols = table.getPrimaryKeyColumns();
                            const pkDefs = pkCols.map(cName => table.columns.find(c => c.name === cName));
                            const basePkVals = pkCols.map(cName => {
                                const idx = table.columns.findIndex(c => c.name === cName);
                                return entry.baseRow[idx];
                            });
                            effectiveEncodedPk = encodeCompositePrimaryKey(basePkVals, pkDefs);
                            writeKey = buildRowKey(entry.tableName, effectiveEncodedPk, entry.schemaName);
                        }

                        const versionedKey = encodeVersionedKey(writeKey, commitTs);

                        if (entry.type === 'put') {
                            let destEncodedPk = effectiveEncodedPk;
                            if (migratedPkTables.has(qualifiedTable)) {
                                const pkCols = table.getPrimaryKeyColumns();
                                const pkDefs = pkCols.map(cName => table.columns.find(c => c.name === cName));
                                const rowPkVals = pkCols.map(cName => {
                                    const idx = table.columns.findIndex(c => c.name === cName);
                                    return entry.row[idx];
                                });
                                destEncodedPk = encodeCompositePrimaryKey(rowPkVals, pkDefs);
                            }
                            if (migratedPkTables.has(qualifiedTable) && !entry.isNew && destEncodedPk !== effectiveEncodedPk) {
                                // Emit a tombstone on the migrated old PK key when a post-ADD_PK UPDATE changed the PK value
                                const destKey = buildRowKey(entry.tableName, destEncodedPk, entry.schemaName);
                                primaryDeletes.push({
                                    type: 'put',
                                    key: encodeVersionedKey(writeKey, commitTs),
                                    value: MVCC_TOMBSTONE
                                });
                                primaryPuts.push({
                                    type: 'put',
                                    key: encodeVersionedKey(destKey, commitTs),
                                    value: toStorageRow(entry.row)
                                });
                                pushGrouped(indexManager.buildUpdateEntriesGrouped(
                                    entry.baseRow, entry.row, effectiveEncodedPk, destEncodedPk,
                                    table, entry.tableName, entry.schemaName, commitTs
                                ));
                            } else {
                                primaryPuts.push({ type: 'put', key: versionedKey, value: toStorageRow(entry.row) });
                                if (entry.isNew) {
                                    statDeltas.set(qualifiedTable, (statDeltas.get(qualifiedTable) ?? 0) + 1);
                                    pushGrouped(indexManager.buildInsertEntriesGrouped(
                                        entry.row, destEncodedPk, table, entry.tableName, entry.schemaName, commitTs
                                    ));
                                } else {
                                    pushGrouped(indexManager.buildUpdateEntriesGrouped(
                                        entry.baseRow, entry.row, effectiveEncodedPk, destEncodedPk,
                                        table, entry.tableName, entry.schemaName, commitTs
                                    ));
                                }
                            }
                        } else {
                            primaryDeletes.push({ type: 'put', key: versionedKey, value: MVCC_TOMBSTONE });
                            statDeltas.set(qualifiedTable, (statDeltas.get(qualifiedTable) ?? 0) - 1);
                            pushGrouped(indexManager.buildDeleteEntriesGrouped(
                                entry.baseRow, effectiveEncodedPk, table, entry.tableName, entry.schemaName, commitTs
                            ));
                        }
                    }

                    // Emit tombstones before puts so key replacements at the same commitTs resolve to puts
                    const lsmBatches = new Map();
                    const primaryEntries = [...primaryDeletes, ...primaryPuts];
                    if (primaryEntries.length > 0) {
                        lsmBatches.set('primary', primaryEntries);
                    }
                    const allIndexNames = new Set([...indexDeletes.keys(), ...indexPuts.keys()]);
                    for (const indexName of allIndexNames) {
                        const merged = [
                            ...(indexDeletes.get(indexName) || []),
                            ...(indexPuts.get(indexName) || [])
                        ];
                        if (merged.length > 0) {
                            lsmBatches.set(indexName, merged);
                        }
                    }
                    return { lsmBatches, statDeltas };
                };

                let publishedCommitTs = null;
                const useAtomicTxDdl = hasCatalogOverlayWrites || hasViewOverlayWrites;

                if (!useAtomicTxDdl) {
                    if (hasOverlayWrites) {
                        const commitTs = await txManager.allocateCommitTs();
                        const { lsmBatches, statDeltas } = buildLsmBatches(commitTs, new Set());
                        if (lsmBatches.size > 0) {
                            txManager.registerPendingCommit(commitTs);
                            let durabilityPromise;
                            try {
                                ({ durabilityPromise } = await unifiedWal.stageMultiLSMBatch(lsmBatches, {
                                    syncCommitMode: gucs.getOrNull('synchronous_commit'),
                                    skipBackpressureWait: true
                                }));
                            } catch (err) {
                                txManager.abortPendingCommit(commitTs);
                                await txManager.persistAbortedCommits().catch(() => {});
                                throw err;
                            }
                            if (trackSsi) {
                                ssiManager.stageCommit(tx.txId, ssiWriteSummary, commitTs, ssiValidatedEdges);
                            }
                            return {
                                deferred: true,
                                durabilityPromise,
                                commitTs,
                                statDeltas,
                                trackSsi,
                                ssiWriteSummary,
                                ssiValidatedEdges
                            };
                        }
                        txManager.publishCommitTs(commitTs);
                        publishedCommitTs = commitTs;
                        for (const [qualifiedName, delta] of statDeltas) {
                            if (delta !== 0) {
                                catalog.updateStats(qualifiedName, delta);
                            }
                        }
                    }
                } else {
                    const droppedCommittedSchemas = new Set();
                    const droppedCommittedTables = new Set();
                    const recreatedSchemas = new Set();
                    const recreatedTables = new Set();
                    const createdInTxTables = new Set();
                    const alterPkCommitTsByOp = new Map();

                    if (hasCatalogOverlayWrites) {
                        for (let opIdx = 0; opIdx < catalogOverlay.ops.length; opIdx++) {
                            const op = catalogOverlay.ops[opIdx];
                            if (op.type === 'CREATE_SCHEMA') {
                                if (droppedCommittedSchemas.has(op.schemaName)) {
                                    recreatedSchemas.add(op.schemaName);
                                }
                            } else if (op.type === 'DROP_SCHEMA') {
                                if (catalog.getSchema(op.schemaName)) {
                                    droppedCommittedSchemas.add(op.schemaName);
                                    const committedSchema = catalog.getSchema(op.schemaName);
                                    for (const tbl of committedSchema.tables.values()) {
                                        droppedCommittedTables.add(`${op.schemaName}.${tbl.name}`);
                                    }
                                }
                                for (const tKey of [...createdInTxTables]) {
                                    if (tKey.startsWith(`${op.schemaName}.`)) {
                                        createdInTxTables.delete(tKey);
                                    }
                                }
                            } else if (op.type === 'CREATE_TABLE') {
                                const qKey = `${op.schemaName}.${op.tableName}`;
                                createdInTxTables.add(qKey);
                                if (droppedCommittedTables.has(qKey)) {
                                    recreatedTables.add(qKey);
                                }
                            } else if (op.type === 'DROP_TABLE') {
                                const qKey = `${op.schemaName}.${op.tableName}`;
                                createdInTxTables.delete(qKey);
                                if (catalog.resolveTable(op.schemaName, op.tableName)) {
                                    droppedCommittedTables.add(qKey);
                                }
                            } else if (op.type === 'ALTER_TABLE_ADD_PK') {
                                const qKey = `${op.schemaName}.${op.tableName}`;
                                if (
                                    !op.skipPkMigration &&
                                    !createdInTxTables.has(qKey) &&
                                    !catalogOverlay.rewrittenCommittedTables?.has(qKey) &&
                                    catalog.resolveTable(op.schemaName, op.tableName)
                                ) {
                                    // eslint-disable-next-line no-await-in-loop
                                    alterPkCommitTsByOp.set(opIdx, await txManager.allocateCommitTs());
                                }
                            }
                        }
                    }

                    const hasRewrittenTables = Boolean(catalogOverlay?.rewrittenCommittedTables?.size > 0);
                    const hasAlteredCommittedIndexes = Boolean(
                        hasCatalogOverlayWrites &&
                        [...catalogOverlay.indexes.values()].some(e => e.op === 'alter' && e.descriptor)
                    );
                    const needsDmlCommitTs = hasOverlayWrites || hasRewrittenTables || hasAlteredCommittedIndexes;
                    const dmlCommitTs = needsDmlCommitTs ? await txManager.allocateCommitTs() : null;
                    const nonCollidingIndexes = [];
                    const collidingIndexes = [];
                    if (hasCatalogOverlayWrites && catalogOverlay.indexes.size > 0) {
                        for (const entry of catalogOverlay.indexes.values()) {
                            if (entry.op !== 'create' || !entry.descriptor) continue;
                            const indexDef = {
                                ...(typeof entry.descriptor.toJSON === 'function' ? entry.descriptor.toJSON() : entry.descriptor),
                                isUncommitted: false
                            };
                            const idxSchema = indexDef.schema ?? 'public';
                            if (catalog.resolveIndex(idxSchema, indexDef.name)) {
                                collidingIndexes.push({ indexDef });
                            } else {
                                // eslint-disable-next-line no-await-in-loop
                                const idxCommitTs = await txManager.allocateCommitTs();
                                nonCollidingIndexes.push({ indexDef, commitTs: idxCommitTs });
                            }
                        }
                    }

                    const allocatedTsList = [];
                    for (const pkTs of alterPkCommitTsByOp.values()) {
                        allocatedTsList.push(pkTs);
                    }
                    if (dmlCommitTs !== null) {
                        allocatedTsList.push(dmlCommitTs);
                    }
                    for (const { commitTs: idxTs } of nonCollidingIndexes) {
                        allocatedTsList.push(idxTs);
                    }
                    for (const ts of allocatedTsList) {
                        txManager.registerPendingCommit(ts);
                    }

                    await catalog.beginTxDdl({
                        txId: tx.txId,
                        allocatedTs: allocatedTsList,
                        createdIndexes: nonCollidingIndexes.map(({ indexDef }) => ({
                            schema: indexDef.schema ?? 'public',
                            name: indexDef.name
                        }))
                    });

                    const migratedPkTables = new Set();
                    const stagedCreatedIndexes = [];
                    let txDdlCommitted = false;

                    try {
                        // Stage 1: Migrate committed primary key storage keys before DML writes & END_TX_DDL.
                        if (hasCatalogOverlayWrites) {
                            for (const [opIdx, pkCommitTs] of alterPkCommitTsByOp.entries()) {
                                const op = catalogOverlay.ops[opIdx];
                                const liveTable = catalog.resolveTable(op.schemaName, op.tableName);
                                migratedPkTables.add(`${op.schemaName}.${op.tableName}`);
                                // eslint-disable-next-line no-await-in-loop
                                await migrateTablePrimaryKey({
                                    catalog,
                                    lsm: effectiveCommitLsm,
                                    indexManager,
                                    unifiedWal,
                                    txManager,
                                    schemaName: op.schemaName,
                                    table: liveTable,
                                    pkColumns: op.columns,
                                    constraintName: op.constraintName,
                                    deferCatalogCommit: true,
                                    allocatedCommitTs: pkCommitTs
                                });
                            }
                        }

                        // Stage 2: Write versioned DML overlay entries, rewritten table tombstones, and altered index syncs.
                        const baseReadTs = txManager.lastCommittedTs;
                        let statDeltas = new Map();
                        if (needsDmlCommitTs) {
                            const built = hasOverlayWrites
                                ? buildLsmBatches(dmlCommitTs, migratedPkTables)
                                : { lsmBatches: new Map(), statDeltas: new Map() };
                            statDeltas = built.statDeltas;
                            if (hasRewrittenTables || hasAlteredCommittedIndexes) {
                                await appendRewrittenStorageAndIndexSyncBatches({
                                    lsmBatches: built.lsmBatches,
                                    statDeltas,
                                    dmlCommitTs,
                                    baseReadTs,
                                    postDdlCatalog,
                                    catalogOverlay,
                                    overlay,
                                    lsm,
                                    effectiveCommitLsm,
                                    indexManager,
                                    droppedCommittedTables
                                });
                            }
                            if (built.lsmBatches.size > 0) {
                                await unifiedWal.multiLSMBatch(built.lsmBatches, {
                                    syncCommitMode: gucs.getOrNull('synchronous_commit')
                                });
                            }
                        }

                        // Stage 3: Backfill non-colliding CREATE INDEX directories at their own commitTs.
                        const renamedFinalKeys = new Set();
                        if (hasCatalogOverlayWrites && catalogOverlay.rewrittenCommittedTables?.size > 0) {
                            const rMap = new Map();
                            for (const op of catalogOverlay.ops) {
                                if (op.type === 'ALTER_RENAME_TABLE') {
                                    rMap.set(`${op.schemaName}.${op.oldName}`, `${op.schemaName}.${op.newName}`);
                                }
                            }
                            for (const origKey of catalogOverlay.rewrittenCommittedTables) {
                                let cur = origKey;
                                const seen = new Set();
                                while (rMap.has(cur) && !seen.has(cur)) {
                                    seen.add(cur);
                                    cur = rMap.get(cur);
                                }
                                renamedFinalKeys.add(cur);
                            }
                        }
                        for (const { indexDef, commitTs: idxCommitTs } of nonCollidingIndexes) {
                            const idxSchema = indexDef.schema ?? 'public';
                            const qTbl = `${idxSchema}.${indexDef.tableName}`;
                            const liveTable = postDdlCatalog.resolveTable(idxSchema, indexDef.tableName);
                            if (!liveTable) continue;
                            const skipDiskScan =
                                createdInTxTables.has(qTbl) ||
                                droppedCommittedTables.has(qTbl) ||
                                Boolean(catalogOverlay.rewrittenCommittedTables?.has(qTbl)) ||
                                renamedFinalKeys.has(qTbl);
                            const usePkForDiskRows = migratedPkTables.has(qTbl);
                            // eslint-disable-next-line no-await-in-loop
                            const index = await indexManager.createIndex(indexDef, liveTable, lsm, {
                                readTs: baseReadTs,
                                commitTs: idxCommitTs,
                                writeOverlay: hasOverlayWrites ? overlay : null,
                                skipDiskScan,
                                usePkForDiskRows
                            });
                            stagedCreatedIndexes.push({ indexDef, index, commitTs: idxCommitTs });
                        }

                        // Stage 4: Build ordered catalog MANIFEST batch and atomically fsync END_TX_DDL.
                        const catalogEdits = [];
                        const pendingSchemaCleanup = [];
                        const pendingTableCleanup = [];
                        const pendingIndexCleanup = [];
                        const activeSchemaDropState = new Set();
                        const activeTableDropState = new Set();
                        const activeIndexDropState = new Set();
                        const runningFksByTable = new Map();

                        const getRunningTableFks = (schemaName, tableName) => {
                            const qKey = `${schemaName}.${tableName}`;
                            if (runningFksByTable.has(qKey)) {
                                return runningFksByTable.get(qKey);
                            }
                            const committed = catalog.resolveTable(schemaName, tableName);
                            const fks = committed?.foreignKeys ? [...committed.foreignKeys] : [];
                            runningFksByTable.set(qKey, fks);
                            return fks;
                        };

                        if (hasCatalogOverlayWrites) {
                            for (let opIdx = 0; opIdx < catalogOverlay.ops.length; opIdx++) {
                                const op = catalogOverlay.ops[opIdx];
                                if (op.type === 'CREATE_SCHEMA') {
                                    if (!catalog.getSchema(op.schemaName) || activeSchemaDropState.has(op.schemaName)) {
                                        activeSchemaDropState.delete(op.schemaName);
                                        catalogEdits.push({
                                            type: 'CREATE_SCHEMA',
                                            name: op.schemaName,
                                            owner: op.owner || 'postgres'
                                        });
                                    }
                                } else if (op.type === 'ALTER_SCHEMA_OWNER') {
                                    catalogEdits.push({
                                        type: 'ALTER_SCHEMA_OWNER',
                                        name: op.schemaName,
                                        owner: op.owner
                                    });
                                } else if (op.type === 'DROP_SCHEMA') {
                                    const committedSchema = catalog.getSchema(op.schemaName);
                                    if (committedSchema && !activeSchemaDropState.has(op.schemaName)) {
                                        const schemaIdxNames = [];
                                        for (const tbl of committedSchema.tables.values()) {
                                            const qKey = `${op.schemaName}.${tbl.name}`;
                                            activeTableDropState.add(qKey);
                                            for (const idx of tbl.indexes.values()) {
                                                schemaIdxNames.push(idx.name);
                                                activeIndexDropState.add(`${op.schemaName}.${idx.name}`);
                                            }
                                        }
                                        const beforeTs = recreatedSchemas.has(op.schemaName) ? dmlCommitTs : null;
                                        catalogEdits.push({
                                            type: 'BEGIN_DROP_SCHEMA',
                                            name: op.schemaName,
                                            indexNames: schemaIdxNames,
                                            beforeTs
                                        });
                                        catalogEdits.push({
                                            type: 'DROP_SCHEMA',
                                            name: op.schemaName
                                        });
                                        pendingSchemaCleanup.push({
                                            schemaName: op.schemaName,
                                            indexNames: schemaIdxNames,
                                            beforeTs
                                        });
                                        activeSchemaDropState.add(op.schemaName);
                                    }
                                } else if (op.type === 'CREATE_TABLE') {
                                    const qKey = `${op.schemaName}.${op.tableName}`;
                                    activeTableDropState.delete(qKey);
                                    const liveFks = resolvedOpFks.get(opIdx) || [];
                                    runningFksByTable.set(qKey, [...liveFks]);
                                    const pkCols = op.primaryKeyColumns ?? null;
                                    catalogEdits.push({
                                        type: 'CREATE_TABLE',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        columns: op.columns,
                                        primaryKey: pkCols && pkCols.length === 1 ? pkCols[0] : null,
                                        primaryKeyColumns: pkCols,
                                        primaryKeyConstraintName: op.primaryKeyConstraintName ?? null,
                                        foreignKeys: liveFks,
                                        checkConstraints: op.checkConstraints || [],
                                        owner: op.owner || 'postgres'
                                    });
                                } else if (op.type === 'ALTER_TABLE_OWNER') {
                                    catalogEdits.push({
                                        type: 'ALTER_TABLE_OWNER',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        owner: op.owner
                                    });
                                } else if (op.type === 'ALTER_TABLE_ADD_PK') {
                                    const pkCols = [...op.columns];
                                    catalogEdits.push({
                                        type: 'UPDATE_TABLE_CONSTRAINTS',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        primaryKey: pkCols.length === 1 ? pkCols[0] : null,
                                        primaryKeyColumns: pkCols,
                                        primaryKeyConstraintName: op.constraintName || `${op.tableName}_pkey`
                                    });
                                } else if (op.type === 'ALTER_TABLE_ADD_FK') {
                                    const qKey = `${op.schemaName}.${op.tableName}`;
                                    const resolvedFk = resolvedOpFks.get(opIdx);
                                    const nextFks = [...getRunningTableFks(op.schemaName, op.tableName), resolvedFk];
                                    runningFksByTable.set(qKey, nextFks);
                                    catalogEdits.push({
                                        type: 'ALTER_ADD_CONSTRAINT',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        constraintType: 'FOREIGN_KEY',
                                        constraint: resolvedFk
                                    });
                                } else if (op.type === 'ALTER_ADD_COLUMN') {
                                    catalogEdits.push({
                                        type: 'ALTER_ADD_COLUMN',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        column: op.column
                                    });
                                } else if (op.type === 'ALTER_DROP_COLUMN') {
                                    catalogEdits.push({
                                        type: 'ALTER_DROP_COLUMN',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        columnName: op.columnName
                                    });
                                } else if (op.type === 'ALTER_COLUMN_TYPE') {
                                    catalogEdits.push({
                                        type: 'ALTER_COLUMN_TYPE',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        columnName: op.columnName,
                                        column: op.column
                                    });
                                } else if (op.type === 'ALTER_COLUMN_DEFAULT') {
                                    catalogEdits.push({
                                        type: 'ALTER_COLUMN_DEFAULT',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        columnName: op.columnName,
                                        hasDefault: op.hasDefault,
                                        defaultExpr: op.defaultExpr
                                    });
                                } else if (op.type === 'ALTER_COLUMN_NOT_NULL') {
                                    catalogEdits.push({
                                        type: 'ALTER_COLUMN_NOT_NULL',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        columnName: op.columnName,
                                        notNull: op.notNull
                                    });
                                } else if (op.type === 'ALTER_RENAME_COLUMN') {
                                    catalogEdits.push({
                                        type: 'ALTER_RENAME_COLUMN',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        oldColumnName: op.oldColumnName,
                                        newColumnName: op.newColumnName
                                    });
                                } else if (op.type === 'ALTER_RENAME_TABLE') {
                                    const oldKey = `${op.schemaName}.${op.oldName}`;
                                    const newKey = `${op.schemaName}.${op.newName}`;
                                    if (runningFksByTable.has(oldKey)) {
                                        runningFksByTable.set(newKey, runningFksByTable.get(oldKey));
                                        runningFksByTable.delete(oldKey);
                                    }
                                    catalogEdits.push({
                                        type: 'ALTER_RENAME_TABLE',
                                        schema: op.schemaName,
                                        oldName: op.oldName,
                                        newName: op.newName
                                    });
                                } else if (op.type === 'ALTER_ADD_CONSTRAINT') {
                                    catalogEdits.push({
                                        type: 'ALTER_ADD_CONSTRAINT',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        constraintType: op.constraintType,
                                        constraint: op.constraint
                                    });
                                } else if (op.type === 'ALTER_DROP_CONSTRAINT') {
                                    if (op.constraintType === 'FOREIGN_KEY') {
                                        const qKey = `${op.schemaName}.${op.tableName}`;
                                        const remaining = getRunningTableFks(op.schemaName, op.tableName)
                                            .filter(fk => fk.name !== op.constraintName);
                                        runningFksByTable.set(qKey, remaining);
                                    }
                                    catalogEdits.push({
                                        type: 'ALTER_DROP_CONSTRAINT',
                                        schema: op.schemaName,
                                        name: op.tableName,
                                        constraintName: op.constraintName,
                                        constraintType: op.constraintType
                                    });
                                } else if (op.type === 'CREATE_SEQUENCE') {
                                    catalogEdits.push(op.edit);
                                } else if (op.type === 'ALTER_SEQUENCE') {
                                    catalogEdits.push(op.edit);
                                } else if (op.type === 'DROP_SEQUENCE') {
                                    catalogEdits.push({
                                        type: 'DROP_SEQUENCE',
                                        schema: op.schemaName,
                                        name: op.seqName
                                    });
                                } else if (op.type === 'CREATE_TYPE') {
                                    catalogEdits.push(op.edit);
                                } else if (op.type === 'DROP_TYPE') {
                                    catalogEdits.push({
                                        type: 'DROP_TYPE',
                                        schema: op.schemaName,
                                        name: op.typeName
                                    });
                                } else if (op.type === 'DROP_TABLE') {
                                    const qKey = `${op.schemaName}.${op.tableName}`;
                                    if (op.cascade) {
                                        const dependents = ForeignKeyManager.findReferencingForeignKeys(
                                            catalog, op.schemaName, op.tableName, { excludeSelf: true }
                                        );
                                        const affectedChildren = new Set();
                                        for (const dep of dependents) {
                                            affectedChildren.add(`${dep.childSchema}.${dep.childTable.name}`);
                                        }
                                        for (const childKey of affectedChildren) {
                                            if (activeTableDropState.has(childKey)) continue;
                                            const dot = childKey.indexOf('.');
                                            const childSchema = childKey.slice(0, dot);
                                            const childName = childKey.slice(dot + 1);
                                            const remaining = getRunningTableFks(childSchema, childName).filter(
                                                fk => !((fk.refSchema ?? childSchema) === op.schemaName && fk.refTable === op.tableName)
                                            );
                                            runningFksByTable.set(childKey, remaining);
                                            catalogEdits.push({
                                                type: 'UPDATE_TABLE_CONSTRAINTS',
                                                schema: childSchema,
                                                name: childName,
                                                foreignKeys: remaining
                                            });
                                        }
                                    }
                                    const committedTable = catalog.resolveTable(op.schemaName, op.tableName);
                                    if (committedTable && !activeTableDropState.has(qKey)) {
                                        const tblIdxNames = catalog.getIndexesForTable(op.tableName, op.schemaName).map(i => i.name);
                                        for (const iName of tblIdxNames) {
                                            activeIndexDropState.add(`${op.schemaName}.${iName}`);
                                        }
                                        const beforeTs = recreatedTables.has(qKey) ? dmlCommitTs : null;
                                        catalogEdits.push({
                                            type: 'BEGIN_DROP_TABLE',
                                            schema: op.schemaName,
                                            name: op.tableName,
                                            indexNames: tblIdxNames,
                                            beforeTs
                                        });
                                        catalogEdits.push({
                                            type: 'DROP_TABLE',
                                            schema: op.schemaName,
                                            name: op.tableName
                                        });
                                        pendingTableCleanup.push({
                                            schemaName: op.schemaName,
                                            tableName: op.tableName,
                                            indexNames: tblIdxNames,
                                            beforeTs
                                        });
                                        activeTableDropState.add(qKey);
                                    }
                                } else if (op.type === 'DROP_INDEX') {
                                    const iKey = `${op.schemaName}.${op.indexName}`;
                                    if (catalog.resolveIndex(op.schemaName, op.indexName) && !activeIndexDropState.has(iKey)) {
                                        catalogEdits.push({
                                            type: 'DROP_INDEX',
                                            schema: op.schemaName,
                                            name: op.indexName
                                        });
                                        const recreatedSameName = collidingIndexes.some(
                                            c => (c.indexDef.schema ?? 'public') === op.schemaName && c.indexDef.name === op.indexName
                                        );
                                        if (!recreatedSameName) {
                                            catalogEdits.push({
                                                type: 'BEGIN_DROP_INDEX',
                                                schema: op.schemaName,
                                                name: op.indexName
                                            });
                                            pendingIndexCleanup.push({ schemaName: op.schemaName, indexName: op.indexName });
                                        }
                                        activeIndexDropState.add(iKey);
                                    }
                                }
                            }

                            for (const { indexDef, commitTs: idxCommitTs } of stagedCreatedIndexes) {
                                const idxSchema = indexDef.schema ?? 'public';
                                catalogEdits.push({
                                    type: 'CREATE_INDEX',
                                    schema: idxSchema,
                                    index: indexDef,
                                    ...(Number.isSafeInteger(idxCommitTs) && idxCommitTs > 0 ? { commitTs: idxCommitTs } : {})
                                });
                            }
                            for (const { indexDef } of collidingIndexes) {
                                const idxSchema = indexDef.schema ?? 'public';
                                catalogEdits.push({
                                    type: 'BEGIN_CREATE_INDEX',
                                    schema: idxSchema,
                                    name: indexDef.name,
                                    indexDef
                                });
                            }

                            for (const [seqKey, seqState] of catalogOverlay.sequences.entries()) {
                                if (!seqState || seqState.dropped) continue;
                                const dotIdx = seqKey.indexOf('.');
                                const seqSchema = dotIdx !== -1 ? seqKey.slice(0, dotIdx) : 'public';
                                if (postDdlCatalog.resolveSequenceKey(seqKey, [seqSchema])) {
                                    catalogEdits.push({
                                        type: 'SET_SEQUENCE',
                                        name: seqKey,
                                        value: seqState.value.toString(),
                                        isCalled: Boolean(seqState.isCalled)
                                    });
                                }
                            }
                        }

                        if (hasViewOverlayWrites) {
                            for (const entry of viewOverlay.values()) {
                                if (entry.op === 'create') {
                                    catalogEdits.push({
                                        type: 'CREATE_VIEW',
                                        schema: entry.schemaName,
                                        name: entry.viewName,
                                        querySql: entry.view.querySql,
                                        columns: (entry.view.columns || []).map(c => (typeof c.toJSON === 'function' ? c.toJSON() : c)),
                                        columnAliases: entry.view.columnAliases ?? null,
                                        owner: entry.view.owner || 'postgres'
                                    });
                                } else if (entry.op === 'drop') {
                                    catalogEdits.push({
                                        type: 'DROP_VIEW',
                                        schema: entry.schemaName,
                                        name: entry.viewName
                                    });
                                }
                            }
                        }

                        await catalog.commitTxDdlEdits(tx.txId, catalogEdits);
                        txDdlCommitted = true;

                        // Stage 5: Post-END_TX_DDL publication, IndexManager metadata sync, & idempotent physical cleanup.
                        if (hasCatalogOverlayWrites) {
                            for (const op of catalogOverlay.ops) {
                                if (op.type === 'ALTER_RENAME_TABLE') {
                                    indexManager.renameTable(op.schemaName, op.oldName, op.newName);
                                } else if (op.type === 'ALTER_RENAME_COLUMN') {
                                    indexManager.renameColumn(op.schemaName, op.tableName, op.oldColumnName, op.newColumnName);
                                }
                            }
                        }
                        for (const { indexDef, index } of stagedCreatedIndexes) {
                            unifiedWal.register(`idx:${indexDef.schema ?? 'public'}.${indexDef.name}`, index.lsm);
                        }

                        const allPublished = [...allocatedTsList].sort((a, b) => a - b);
                        for (const ts of allPublished) {
                            const replRec = databaseManager.replicationManager?.recordCommitTs(currentDbName, ts);
                            if (replRec?.flushPromise) {
                                // eslint-disable-next-line no-await-in-loop
                                await replRec.flushPromise;
                                // eslint-disable-next-line no-await-in-loop
                                await databaseManager.replicationManager.waitForSyncReplication(replRec.lsn, gucs.getOrNull('synchronous_commit'));
                            }
                            txManager.publishCommitTs(ts);
                            publishedCommitTs = ts;
                        }

                        for (const [qualifiedName, delta] of statDeltas) {
                            if (delta !== 0) {
                                const dotIdx = qualifiedName.indexOf('.');
                                const sName = dotIdx !== -1 ? qualifiedName.slice(0, dotIdx) : 'public';
                                const tName = dotIdx !== -1 ? qualifiedName.slice(dotIdx + 1) : qualifiedName;
                                if (catalog.resolveTable(sName, tName)) {
                                    catalog.updateStats(qualifiedName, delta);
                                }
                            }
                        }

                        for (const { schemaName, indexName } of pendingIndexCleanup) {
                            unifiedWal.unregister(`idx:${schemaName}.${indexName}`);
                            // eslint-disable-next-line no-await-in-loop
                            await indexManager.dropIndex(indexName, true, schemaName);
                            // eslint-disable-next-line no-await-in-loop
                            await catalog.dropIndex(indexName, true, schemaName);
                        }

                        for (const { schemaName, tableName, indexNames, beforeTs } of pendingTableCleanup) {
                            for (const idxName of indexNames) {
                                unifiedWal.unregister(`idx:${schemaName}.${idxName}`);
                                // eslint-disable-next-line no-await-in-loop
                                await indexManager.dropIndex(idxName, true, schemaName);
                            }
                            const { startKey, endKey } = buildRowScanRange(tableName, schemaName);
                            // eslint-disable-next-line no-await-in-loop
                            await deleteLsmKeysByRange(startKey, endKey, beforeTs);
                            // eslint-disable-next-line no-await-in-loop
                            await catalog.clearTableDropPending(schemaName, tableName);
                        }

                        for (const { schemaName, indexNames, beforeTs } of pendingSchemaCleanup) {
                            for (const idxName of indexNames) {
                                unifiedWal.unregister(`idx:${schemaName}.${idxName}`);
                                // eslint-disable-next-line no-await-in-loop
                                await indexManager.dropIndex(idxName, true, schemaName);
                            }
                            // eslint-disable-next-line no-await-in-loop
                            await deleteLsmKeysByRange(`row:${schemaName}.`, `row:${schemaName}/`, beforeTs);
                            // eslint-disable-next-line no-await-in-loop
                            await catalog.clearSchemaDropPending(schemaName);
                        }

                        for (const { indexDef } of collidingIndexes) {
                            const idxSchema = indexDef.schema ?? 'public';
                            unifiedWal.unregister(`idx:${idxSchema}.${indexDef.name}`);
                            // eslint-disable-next-line no-await-in-loop
                            await indexManager.dropIndex(indexDef.name, true, idxSchema);
                            const liveTable = catalog.resolveTable(idxSchema, indexDef.tableName);
                            if (!liveTable) continue;
                            // eslint-disable-next-line no-await-in-loop
                            const cIdxTs = await txManager.allocateCommitTs();
                            // eslint-disable-next-line no-await-in-loop
                            const idxInstance = await indexManager.createIndex(indexDef, liveTable, lsm, {
                                readTs: txManager.lastCommittedTs,
                                commitTs: cIdxTs
                            });
                            unifiedWal.register(`idx:${idxSchema}.${indexDef.name}`, idxInstance.lsm);
                            // eslint-disable-next-line no-await-in-loop
                            await catalog.createIndex(indexDef, { commitTs: cIdxTs });
                            const replRec = databaseManager.replicationManager?.recordCommitTs(currentDbName, cIdxTs);
                            if (replRec?.flushPromise) {
                                // eslint-disable-next-line no-await-in-loop
                                await replRec.flushPromise;
                                // eslint-disable-next-line no-await-in-loop
                                await databaseManager.replicationManager.waitForSyncReplication(replRec.lsn, gucs.getOrNull('synchronous_commit'));
                            }
                            txManager.publishCommitTs(cIdxTs);
                            publishedCommitTs = cIdxTs;
                        }
                    } catch (txDdlErr) {
                        if (!txDdlCommitted) {
                            for (const ts of allocatedTsList) {
                                txManager.abortPendingCommit(ts);
                            }
                            await txManager.persistAbortedCommits().catch(() => {});
                            for (const { indexDef, index } of stagedCreatedIndexes) {
                                // eslint-disable-next-line no-await-in-loop
                                await index.close().catch(() => {});
                                // eslint-disable-next-line no-await-in-loop
                                await indexManager.cleanupOrphanedIndex(indexDef.name, indexDef.schema ?? 'public').catch(() => {});
                            }
                            await catalog.abortTxDdl(tx.txId).catch(() => {});
                        }
                        throw txDdlErr;
                    }
                }

                if (trackSsi) {
                    const finalCommitTs = publishedCommitTs !== null ? publishedCommitTs : txManager.lastCommittedTs;
                    ssiManager.finalizeCommit(tx.txId, ssiWriteSummary, finalCommitTs, ssiValidatedEdges);
                }

                // Mark committed BEFORE releasing resources so Strict-2PL lock release runs
                // after publishCommitTs (waking waiters always observe the new version) and
                // SSI state is retained as COMMITTED rather than aborted.
                tx.committed = true;
                finalizeCommittedSessionState(tx, session, gucs);
                return { deferred: false, response: `{"status":"ok"}\0` };
            });

            if (txOutcome.deferred) {
                const tx = session.transaction;
                try {
                    await txOutcome.durabilityPromise;
                } catch (err) {
                    txManager.abortPendingCommit(txOutcome.commitTs);
                    await txManager.persistAbortedCommits().catch(() => {});
                    throw err;
                }
                txManager.publishCommitTs(txOutcome.commitTs);
                if (txOutcome.trackSsi) {
                    ssiManager.finalizeCommit(
                        tx.txId,
                        txOutcome.ssiWriteSummary,
                        txOutcome.commitTs,
                        txOutcome.ssiValidatedEdges
                    );
                }
                for (const [qualifiedName, delta] of txOutcome.statDeltas) {
                    if (delta !== 0) {
                        catalog.updateStats(qualifiedName, delta);
                    }
                }
                tx.committed = true;
                finalizeCommittedSessionState(tx, session, gucs);
                return `{"status":"ok"}\0`;
            }

            return txOutcome.response;
        } catch (err) {
            // COMMIT terminates the transaction block even when commit-time validation or durability fails
            rollbackTransactionState(session, gucs);
            getMetricsRegistry().recordTransaction('error');
            throw err;
        }
    } else if (ast.type === 'ROLLBACK_TRANSACTION') {
        if (!session || !session.transaction) {
            return `{"status":"ok","command":"ROLLBACK","notice":{"severity":"WARNING","code":"25P01","message":"there is no transaction in progress"}}\0`;
        }
        rollbackTransactionState(session, gucs);
        getMetricsRegistry().recordTransaction('rollback');
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'SAVEPOINT_STATEMENT') {
        if (!session || !session.transaction) {
            throw new ValidationError('SAVEPOINT can only be used in transaction blocks', '25P01');
        }
        const tx = session.transaction;
        if (!Array.isArray(tx.savepoints)) {
            tx.savepoints = [];
        }
        tx.savepoints.push({
            name: ast.name,
            writeOverlay: cloneWriteOverlay(tx.writeOverlay),
            viewOverlay: cloneViewOverlay(tx.viewOverlay),
            catalogOverlay: cloneCatalogOverlay(tx.catalogOverlay),
            heldLocks: tx.lockManager ? tx.lockManager.snapshotHeldLocks(tx.txId) : new Map(),
            gucSnapshot: gucs.snapshot(),
            localGucs: new Map(tx.localGucs),
            sessionUser: getSessionUser(session),
            localSessionUser: tx.localSessionUser,
            deferredConstraints: new Map(tx.deferredConstraints || []),
            deferredAll: tx.deferredAll ?? null,
            pendingNotifications: (tx.pendingNotifications || []).map(n => ({ ...n })),
            pendingListenOps: (tx.pendingListenOps || []).map(op => ({ ...op }))
        });
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'ROLLBACK_TO_SAVEPOINT_STATEMENT') {
        if (!session || !session.transaction) {
            throw new ValidationError('ROLLBACK TO SAVEPOINT can only be used in transaction blocks', '25P01');
        }
        rollbackToSavepoint(session, gucs, ast.name);
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'RELEASE_SAVEPOINT_STATEMENT') {
        if (!session || !session.transaction) {
            throw new ValidationError('RELEASE SAVEPOINT can only be used in transaction blocks', '25P01');
        }
        const tx = session.transaction;
        const savepoints = tx.savepoints || [];
        let idx = -1;
        for (let i = savepoints.length - 1; i >= 0; i--) {
            if (savepoints[i].name === ast.name) {
                idx = i;
                break;
            }
        }
        if (idx === -1) {
            throw new ValidationError(`savepoint "${ast.name}" does not exist`, '3B001');
        }
        tx.savepoints.length = idx;
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'CHECKPOINT_STATEMENT') {
        assertSuperuser(databaseManager, currentUser, 'must be superuser to execute CHECKPOINT');
        await catalog.flushStats();
        await lsm.checkpoint();
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'BACKUP_STATEMENT') {
        assertSuperuser(databaseManager, currentUser, 'must be superuser to execute BACKUP');
        await databaseManager.backup(ast.targetPath, {
            scope: ast.scope,
            database: ast.scope === 'database' ? currentDbName : undefined
        });
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'PROMOTE_STATEMENT') {
        assertSuperuser(databaseManager, currentUser, 'must be superuser to execute PROMOTE');
        if (!databaseManager.isStandby()) {
            throw new ValidationError('Server is not in recovery / standby mode', '55000');
        }
        const promo = await databaseManager.promote();
        return `${JSON.stringify({ status: 'ok', command: 'PROMOTE', timeline: promo.timeline, promotedLsn: promo.promotedLsn })}\0`;
    } else if (ast.type === 'CREATE_SCHEMA_STATEMENT') {
        assertDatabasePrivilege(databaseManager, currentDbName, currentUser, 'CREATE');
        if (ast.schemaName.startsWith('rel_')) {
            throw new ValidationError(`Schema name cannot start with reserved prefix 'rel_'`, '42939');
        }
        const owner = ast.authorization || currentUser;
        if (ast.authorization) {
            if (!databaseManager.getRole(ast.authorization)) {
                throw new ValidationError(`Role "${ast.authorization}" does not exist`, '42704');
            }
            if (
                ast.authorization !== currentUser &&
                !isSuperuser(databaseManager, currentUser) &&
                !isMemberOf(databaseManager, currentUser, ast.authorization)
            ) {
                throw new ValidationError(`must be member of role "${ast.authorization}"`, '42501');
            }
        }
        if (session && session.transaction) {
            if (effectiveCatalog.getSchema(ast.schemaName)) {
                if (ast.ifNotExists) {
                    return `{"status":"ok"}\0`;
                }
                throw new ValidationError(`Schema ${ast.schemaName} already exists`, '42P06');
            }
            const ov = ensureCatalogOverlay(session.transaction);
            ov.schemas.set(ast.schemaName, {
                op: 'create',
                schemaName: ast.schemaName,
                descriptor: new SchemaDescriptor(ast.schemaName, new Map(), null, false, new Map(), { owner })
            });
            ov.ops.push({
                type: 'CREATE_SCHEMA',
                schemaName: ast.schemaName,
                owner,
                ifNotExists: Boolean(ast.ifNotExists)
            });
            bumpCatalogOverlayVersion(ov);
            return `{"status":"ok"}\0`;
        }
        return await commitMutex.runExclusive(async () => {
            if (catalog.getSchema(ast.schemaName)) {
                if (ast.ifNotExists) {
                    return `{"status":"ok"}\0`;
                }
                throw new ValidationError(`Schema ${ast.schemaName} already exists`, '42P06');
            }
            await catalog.createSchema(ast.schemaName, { owner });
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'ALTER_SCHEMA_STATEMENT') {
        const validateAlterSchema = (targetCatalog) => {
            assertWritableSchema(ast.schemaName);
            const schema = targetCatalog.getSchema(ast.schemaName);
            if (!schema) {
                throw new ValidationError(`Schema ${ast.schemaName} doesn't exist`, '3F000');
            }
            assertObjectOwner(databaseManager, currentUser, schema.owner, 'schema', ast.schemaName);
            if (!databaseManager.getRole(ast.owner)) {
                throw new ValidationError(`Role "${ast.owner}" does not exist`, '42704');
            }
            if (!isSuperuser(databaseManager, currentUser)) {
                if (!isMemberOf(databaseManager, currentUser, ast.owner)) {
                    throw new ValidationError(`must be member of role "${ast.owner}"`, '42501');
                }
                assertDatabasePrivilege(databaseManager, currentDbName, currentUser, 'CREATE');
            }
            return schema;
        };
        if (session && session.transaction) {
            const schema = validateAlterSchema(effectiveCatalog);
            const ov = ensureCatalogOverlay(session.transaction);
            const cloned = cloneSchemaDescriptor(schema);
            cloned.owner = ast.owner;
            const prev = ov.schemas.get(ast.schemaName);
            ov.schemas.set(ast.schemaName, {
                op: prev?.op === 'create' ? 'create' : 'alter',
                schemaName: ast.schemaName,
                descriptor: cloned
            });
            ov.ops.push({ type: 'ALTER_SCHEMA_OWNER', schemaName: ast.schemaName, owner: ast.owner });
            bumpCatalogOverlayVersion(ov);
            return `{"status":"ok"}\0`;
        }
        return await commitMutex.runExclusive(async () => {
            validateAlterSchema(catalog);
            await catalog.alterSchemaOwner(ast.schemaName, ast.owner);
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'DROP_SCHEMA_STATEMENT') {
        if (ast.schemaName.startsWith('rel_') || ast.schemaName === 'pg_catalog' || ast.schemaName === 'information_schema') {
            throw new ValidationError(`Cannot drop system schema ${ast.schemaName}`, '42501');
        }
        if (session && session.transaction) {
            const tx = session.transaction;
            const initialSchema = effectiveCatalog.getSchema(ast.schemaName);
            if (!initialSchema) {
                if (ast.ifExists) {
                    return `{"status":"ok"}\0`;
                }
                throw new ValidationError(`Schema ${ast.schemaName} doesn't exist`, '3F000');
            }
            const lockRequests = [...initialSchema.tables.values()].map(t => ({
                schemaName: ast.schemaName,
                tableName: t.name,
                mode: 'ACCESS EXCLUSIVE'
            }));
            return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, () => {
                const schema = effectiveCatalog.getSchema(ast.schemaName);
                if (!schema) {
                    if (ast.ifExists) {
                        return `{"status":"ok"}\0`;
                    }
                    throw new ValidationError(`Schema ${ast.schemaName} doesn't exist`, '3F000');
                }
                assertObjectOwner(databaseManager, currentUser, schema.owner, 'schema', ast.schemaName);
                if ((schema.tables.size > 0 || schema.views.size > 0) && !ast.cascade) {
                    throw new ValidationError(`Schema ${ast.schemaName} is not empty and cascade is false`, '2BP01');
                }
                const ov = ensureCatalogOverlay(tx);
                for (const tbl of schema.tables.values()) {
                    purgeWriteOverlayForTable(tx.writeOverlay, ast.schemaName, tbl.name);
                    const qKey = `${ast.schemaName}.${tbl.name}`;
                    if (catalog.resolveTable(ast.schemaName, tbl.name)) {
                        ov.droppedCommittedTables.add(qKey);
                    }
                    ov.tables.set(qKey, {
                        op: 'drop',
                        schemaName: ast.schemaName,
                        tableName: tbl.name,
                        descriptor: null,
                        createdInTx: false
                    });
                    for (const idx of effectiveCatalog.getIndexesForTable(tbl.name, ast.schemaName)) {
                        const iKey = `${ast.schemaName}.${idx.name}`;
                        if (catalog.resolveIndex(ast.schemaName, idx.name)) {
                            ov.indexes.set(iKey, { op: 'drop', schemaName: ast.schemaName, indexName: idx.name, descriptor: null });
                        } else {
                            ov.indexes.delete(iKey);
                        }
                    }
                }
                if (tx.viewOverlay && tx.viewOverlay.size > 0) {
                    for (const [vKey, vEntry] of tx.viewOverlay.entries()) {
                        if (vEntry.schemaName === ast.schemaName) {
                            tx.viewOverlay.delete(vKey);
                        }
                    }
                }
                for (const seqKey of ov.sequences.keys()) {
                    if (seqKey.startsWith(`${ast.schemaName}.`)) {
                        ov.sequences.delete(seqKey);
                    }
                }
                ov.schemas.set(ast.schemaName, { op: 'drop', schemaName: ast.schemaName, descriptor: null });
                ov.ops.push({
                    type: 'DROP_SCHEMA',
                    schemaName: ast.schemaName,
                    cascade: Boolean(ast.cascade),
                    ifExists: Boolean(ast.ifExists)
                });
                bumpCatalogOverlayVersion(ov);
                tx.viewOverlayVersion = (tx.viewOverlayVersion ?? 0) + 1;
                return `{"status":"ok"}\0`;
            });
        }
        const preSchema = catalog.getSchema(ast.schemaName);
        const lockRequests = preSchema
            ? [...preSchema.tables.values()].map(t => ({ schemaName: ast.schemaName, tableName: t.name, mode: 'ACCESS EXCLUSIVE' }))
            : [];
        return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async () => {
            return await commitMutex.runExclusive(async () => {
                const schema = catalog.getSchema(ast.schemaName);
                if (!schema) {
                    if (ast.ifExists) {
                        return `{"status":"ok"}\0`;
                    }
                    throw new ValidationError(`Schema ${ast.schemaName} doesn't exist`, '3F000');
                }
                assertObjectOwner(databaseManager, currentUser, schema.owner, 'schema', ast.schemaName);
                if ((schema.tables.size > 0 || schema.views.size > 0) && !ast.cascade) {
                    throw new ValidationError(`Schema ${ast.schemaName} is not empty and cascade is false`, '2BP01');
                }

                const schemaIndexes = [];
                for (const table of schema.tables.values()) {
                    for (const idx of table.indexes.values()) {
                        schemaIndexes.push(idx);
                    }
                }

                // Record pending drop in MANIFEST before mutating catalog/storage for crash safety
                await catalog.markSchemaDropPending(ast.schemaName, schemaIndexes.map(i => i.name));

                for (const idx of schemaIndexes) {
                    unifiedWal.unregister(`idx:${ast.schemaName}.${idx.name}`);
                }

                await catalog.dropSchema(ast.schemaName, ast.cascade);

                for (const idx of schemaIndexes) {
                    // eslint-disable-next-line no-await-in-loop
                    await indexManager.dropIndex(idx.name, true, ast.schemaName);
                }

                // '/' (ASCII 47) is the exact successor of '.' (ASCII 46)
                await deleteLsmKeysByRange(`row:${ast.schemaName}.`, `row:${ast.schemaName}/`);
                await catalog.clearSchemaDropPending(ast.schemaName);
                return `{"status":"ok"}\0`;
            });
        });
    } else if (ast.type === 'CREATE_TABLE_EXPRESSION') {
        const prepareCreateTable = (targetCatalog, targetTables) => {
            let targetSchema = ast.schemaName;
            if (!targetSchema) {
                targetSchema = searchPath.find(s => !s.startsWith('rel_') && s !== 'pg_catalog' && s !== 'information_schema' && targetCatalog.getSchema(s));
                if (!targetSchema) {
                    throw new ValidationError('No schema has been selected to create in', '3F000');
                }
            }
            assertWritableSchema(targetSchema);
            const targetSchemaDesc = targetCatalog.getSchema(targetSchema);
            if (!targetSchemaDesc) {
                throw new ValidationError(`Schema ${targetSchema} doesn't exist`, '3F000');
            }
            assertSchemaPrivilege(databaseManager, targetSchemaDesc, currentUser, 'CREATE');
            if (targetCatalog.resolveTable(targetSchema, ast.tableName) || targetCatalog.resolveView(targetSchema, ast.tableName)) {
                if (ast.ifNotExists) {
                    return { alreadyExists: true };
                }
                throw new ValidationError(`Table ${ast.tableName} already exists`, '42P07');
            }
            const rawColumns = ast.expressions.filter(exp => exp.type === 'COLUMN_DEFINITION');
            const columns = rawColumns.map(col => {
                if (TypeSystem.isBuiltinType(col.dataType)) return col;
                const isArr = TypeSystem.isArrayType(col.dataType);
                const enumRec = targetCatalog.resolveEnumType?.(col.dataType, searchPath);
                if (!enumRec) {
                    throw new ValidationError(`type "${col.dataType}" does not exist`, '42704');
                }
                return {
                    ...col,
                    dataType: isArr ? `${enumRec.typeName}[]` : enumRec.typeName,
                    enumLabels: [...enumRec.labels],
                    enumOid: enumRec.oid ?? null
                };
            });
            validateColumnDefaults(columns, targetCatalog, targetTables, session);
            const checkConstraints = ast.checkConstraints || [];
            validateCheckConstraints(checkConstraints, ast.tableName, targetSchema, columns, targetCatalog);
            const uniqueConstraints = ast.uniqueConstraints || [];
            for (const uq of uniqueConstraints) {
                if (targetCatalog.hasIndex(uq.name, targetSchema)) {
                    throw new ValidationError(`Relation "${uq.name}" already exists in schema ${targetSchema}`, '42P07');
                }
            }

            const resolvedForeignKeys = validateAndResolveForeignKeys({
                catalog: targetCatalog,
                targetSchema,
                tableName: ast.tableName,
                columns,
                primaryKeyColumns: ast.primaryKeyColumns ?? null,
                uniqueConstraints,
                foreignKeys: ast.foreignKeys || [],
                searchPath
            });
            for (const fk of resolvedForeignKeys) {
                const refSchemaDesc = targetCatalog.getSchema(fk.refSchema);
                if (refSchemaDesc) {
                    assertSchemaPrivilege(databaseManager, refSchemaDesc, currentUser, 'USAGE');
                }
                const refTableDesc = targetCatalog.resolveTable(fk.refSchema, fk.refTable);
                if (refTableDesc) {
                    assertRelationPrivilege(databaseManager, refTableDesc, currentUser, 'REFERENCES');
                }
            }
            return { targetSchema, columns, checkConstraints, uniqueConstraints, resolvedForeignKeys };
        };

        if (session && session.transaction) {
            const prepared = prepareCreateTable(effectiveCatalog, effectiveTables);
            if (prepared.alreadyExists) {
                return `{"status":"ok"}\0`;
            }
            const { targetSchema, columns, checkConstraints, uniqueConstraints, resolvedForeignKeys } = prepared;
            const ov = ensureCatalogOverlay(session.transaction);
            const builtTable = buildOverlayTableDescriptor({
                schemaName: targetSchema,
                tableName: ast.tableName,
                columns,
                primaryKeyColumns: ast.primaryKeyColumns ?? null,
                primaryKeyConstraintName: ast.primaryKeyConstraintName ?? null,
                foreignKeys: resolvedForeignKeys,
                checkConstraints,
                owner: currentUser
            });
            for (const col of builtTable.columns) {
                if (col.isSerial) {
                    const seqKey = col.sequenceName || `${targetSchema}.${ast.tableName}_${col.name}_seq`;
                    ov.sequences.set(seqKey, { value: 1n, isCalled: false });
                }
            }
            ov.tables.set(`${targetSchema}.${ast.tableName}`, {
                op: 'create',
                schemaName: targetSchema,
                tableName: ast.tableName,
                descriptor: builtTable,
                createdInTx: true
            });
            for (const uq of uniqueConstraints) {
                ov.indexes.set(`${targetSchema}.${uq.name}`, {
                    op: 'create',
                    schemaName: targetSchema,
                    indexName: uq.name,
                    descriptor: new IndexDescriptor({
                        name: uq.name,
                        tableName: ast.tableName,
                        schema: targetSchema,
                        columns: uq.columns,
                        includeColumns: [],
                        unique: true,
                        encodingVersion: 2,
                        isUncommitted: true
                    })
                });
            }
            ov.ops.push({
                type: 'CREATE_TABLE',
                schemaName: targetSchema,
                tableName: ast.tableName,
                columns: builtTable.columns.map(c => c.toJSON()),
                primaryKeyColumns: ast.primaryKeyColumns ?? null,
                primaryKeyConstraintName: ast.primaryKeyConstraintName ?? null,
                foreignKeys: resolvedForeignKeys,
                rawForeignKeys: ast.foreignKeys || [],
                uniqueConstraints,
                checkConstraints,
                searchPath: [...searchPath],
                owner: currentUser
            });
            bumpCatalogOverlayVersion(ov);
            return `{"status":"ok"}\0`;
        }

        return await commitMutex.runExclusive(async () => {
            const prepared = prepareCreateTable(catalog, catalog.tables);
            if (prepared.alreadyExists) {
                return `{"status":"ok"}\0`;
            }
            const { targetSchema, columns, checkConstraints, uniqueConstraints, resolvedForeignKeys } = prepared;

            const createdTable = await catalog.createTable(targetSchema, ast.tableName, columns, {
                primaryKeyColumns: ast.primaryKeyColumns ?? null,
                primaryKeyConstraintName: ast.primaryKeyConstraintName ?? null,
                foreignKeys: resolvedForeignKeys,
                checkConstraints,
                owner: currentUser
            });

            // Automatically create backing unique secondary indexes for column/table-level UNIQUE constraints
            for (const uq of uniqueConstraints) {
                const indexDef = {
                    name: uq.name,
                    tableName: ast.tableName,
                    schema: targetSchema,
                    columns: uq.columns,
                    includeColumns: [],
                    unique: true,
                    encodingVersion: 2
                };
                // eslint-disable-next-line no-await-in-loop
                await catalog.markIndexPending(indexDef.name, 'CREATE', indexDef, targetSchema);
                const readTs = txManager.lastCommittedTs;
                // eslint-disable-next-line no-await-in-loop
                const commitTs = await txManager.allocateCommitTs();
                // eslint-disable-next-line no-await-in-loop
                const index = await indexManager.createIndex(indexDef, createdTable, lsm, { readTs, commitTs, session });
                unifiedWal.register(`idx:${targetSchema}.${indexDef.name}`, index.lsm);
                // eslint-disable-next-line no-await-in-loop
                await catalog.createIndex(indexDef, { commitTs });
                const replRec = databaseManager.replicationManager?.recordCommitTs(currentDbName, commitTs);
                if (replRec?.flushPromise) {
                    // eslint-disable-next-line no-await-in-loop
                    await replRec.flushPromise;
                    // eslint-disable-next-line no-await-in-loop
                    await databaseManager.replicationManager.waitForSyncReplication(replRec.lsn, gucs.getOrNull('synchronous_commit'));
                }
                txManager.publishCommitTs(commitTs);
            }

            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'CREATE_VIEW_STATEMENT') {
        const tx = session?.transaction || null;
        const validateAndPrepareCreateView = (viewOverlay, targetCatalog) => {
            let targetSchema = ast.schemaName;
            if (!targetSchema) {
                targetSchema = searchPath.find(s => !s.startsWith('rel_') && s !== 'pg_catalog' && s !== 'information_schema' && targetCatalog.getSchema(s));
                if (!targetSchema) {
                    throw new ValidationError('No schema has been selected to create in', '3F000');
                }
            }
            assertWritableSchema(targetSchema);
            const schema = targetCatalog.getSchema(targetSchema);
            if (!schema) {
                throw new ValidationError(`Schema ${targetSchema} doesn't exist`, '3F000');
            }
            assertSchemaPrivilege(databaseManager, schema, currentUser, 'CREATE');
            if (schema.tables.has(ast.viewName)) {
                throw new ValidationError(
                    `Relation "${ast.viewName}" already exists as a table in schema ${targetSchema}`,
                    ast.orReplace ? '42809' : '42P07'
                );
            }
            const existingView = resolveEffectiveView(targetCatalog, viewOverlay, targetSchema, ast.viewName);
            if (existingView) {
                if (ast.ifNotExists) {
                    return { skip: true, targetSchema };
                }
                if (!ast.orReplace) {
                    throw new ValidationError(`View ${ast.viewName} already exists in schema ${targetSchema}`, '42P07');
                }
                assertObjectOwner(databaseManager, currentUser, existingView.owner, 'view', ast.viewName);
            }
            const viewBinder = new Binder(
                targetCatalog,
                searchPath,
                [],
                viewOverlay,
                { databaseManager, activeRole: currentUser }
            );
            const boundQuery = viewBinder.bind(ast.query);
            const colDescriptors = viewBinder.deriveQueryOutputColumns(boundQuery, ast.columnAliases || null);
            return { skip: false, targetSchema, existingView, colDescriptors };
        };

        if (tx) {
            const viewOverlay = tx.viewOverlay instanceof Map ? tx.viewOverlay : (tx.viewOverlay = new Map());
            const prep = validateAndPrepareCreateView(viewOverlay, effectiveCatalog);
            if (prep.skip) {
                return `{"status":"ok"}\0`;
            }
            const key = `${prep.targetSchema}.${ast.viewName}`;
            const prevEntry = viewOverlay.get(key);
            const replacesDrop = prevEntry?.op === 'drop' || Boolean(prevEntry?.replacesDrop);
            const dropIfExists = prevEntry?.op === 'drop' ? Boolean(prevEntry.ifExists) : Boolean(prevEntry?.dropIfExists);
            const view = new ViewDescriptor(
                ast.viewName,
                ast.querySql,
                prep.colDescriptors,
                prep.targetSchema,
                prep.existingView?.oid ?? null,
                ast.columnAliases || null,
                { owner: prep.existingView?.owner || currentUser }
            );
            viewOverlay.set(key, {
                op: 'create',
                schemaName: prep.targetSchema,
                viewName: ast.viewName,
                view,
                orReplace: Boolean(ast.orReplace),
                ifNotExists: Boolean(ast.ifNotExists),
                replacesDrop,
                dropIfExists
            });
            tx.viewOverlayVersion = (tx.viewOverlayVersion ?? 0) + 1;
            return `{"status":"ok"}\0`;
        }

        return await commitMutex.runExclusive(async () => {
            const prep = validateAndPrepareCreateView(null, catalog);
            if (!prep.skip) {
                await catalog.createView(
                    prep.targetSchema,
                    ast.viewName,
                    ast.querySql,
                    prep.colDescriptors,
                    ast.columnAliases || null,
                    ast.orReplace,
                    ast.ifNotExists,
                    { owner: prep.existingView?.owner || currentUser }
                );
            }
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'ALTER_VIEW_STATEMENT') {
        return await commitMutex.runExclusive(async () => {
            if (ast.schemaName) {
                assertWritableSchema(ast.schemaName);
            }
            const resolved = ast.schemaName
                ? (() => {
                    const sc = catalog.getSchema(ast.schemaName);
                    if (sc && !hasSchemaPrivilege(databaseManager, sc, currentUser, 'USAGE')) {
                        throw new ValidationError(`permission denied for schema ${ast.schemaName}`, '42501');
                    }
                    const vw = catalog.resolveView(ast.schemaName, ast.viewName);
                    return vw ? { schema: ast.schemaName, view: vw } : null;
                })()
                : resolveEffectiveViewBySearchPath(catalog, null, ast.viewName, searchPath);
            if (!resolved) {
                const displayName = ast.schemaName ? `${ast.schemaName}.${ast.viewName}` : ast.viewName;
                throw new ValidationError(`View ${displayName} doesn't exist`, '42P01');
            }
            const { schema: schemaName, view } = resolved;
            assertWritableSchema(schemaName);
            assertObjectOwner(databaseManager, currentUser, view.owner, 'view', view.name);
            if (!databaseManager.getRole(ast.owner)) {
                throw new ValidationError(`Role "${ast.owner}" does not exist`, '42704');
            }
            if (!isSuperuser(databaseManager, currentUser)) {
                if (!isMemberOf(databaseManager, currentUser, ast.owner)) {
                    throw new ValidationError(`must be member of role "${ast.owner}"`, '42501');
                }
                const sc = catalog.getSchema(schemaName);
                assertSchemaPrivilege(databaseManager, sc, currentUser, 'CREATE');
            }
            await catalog.alterViewOwner(schemaName, view.name, ast.owner);
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'DROP_VIEW_STATEMENT') {
        const resolveDropTarget = (viewOverlay, targetCatalog) => {
            let schemaName = ast.schemaName;
            if (!schemaName) {
                const resolvedView = resolveEffectiveViewBySearchPath(targetCatalog, viewOverlay, ast.viewName, searchPath);
                if (resolvedView) {
                    schemaName = resolvedView.schema;
                } else {
                    const resolvedTable = targetCatalog.resolveTableBySearchPath(ast.viewName, searchPath);
                    if (resolvedTable) {
                        throw new ValidationError(`"${ast.viewName}" is not a view`, '42809');
                    }
                    if (ast.ifExists) {
                        return { skip: true, schemaName: null };
                    }
                    throw new ValidationError(`View ${ast.viewName} doesn't exist`, '42P01');
                }
            } else {
                const sc = targetCatalog.getSchema(schemaName);
                if (sc && !hasSchemaPrivilege(databaseManager, sc, currentUser, 'USAGE')) {
                    throw new ValidationError(`permission denied for schema ${schemaName}`, '42501');
                }
            }
            assertWritableSchema(schemaName);
            return { skip: false, schemaName };
        };

        const tx = session?.transaction || null;
        if (tx) {
            const viewOverlay = tx.viewOverlay instanceof Map ? tx.viewOverlay : (tx.viewOverlay = new Map());
            const { skip, schemaName } = resolveDropTarget(viewOverlay, effectiveCatalog);
            if (skip) {
                return `{"status":"ok"}\0`;
            }
            const schema = effectiveCatalog.getSchema(schemaName);
            if (schema && schema.tables.has(ast.viewName)) {
                throw new ValidationError(`"${ast.viewName}" is not a view`, '42809');
            }
            const existingView = resolveEffectiveView(effectiveCatalog, viewOverlay, schemaName, ast.viewName);
            if (!existingView) {
                if (ast.ifExists) {
                    return `{"status":"ok"}\0`;
                }
                throw new ValidationError(`View ${ast.viewName} doesn't exist`, '42P01');
            }
            if (
                !isObjectOwner(databaseManager, currentUser, existingView.owner) &&
                !isObjectOwner(databaseManager, currentUser, schema?.owner)
            ) {
                throw new ValidationError(`must be owner of view ${ast.viewName}`, '42501');
            }
            const key = `${schemaName}.${ast.viewName}`;
            const preViewCatalog = hasCatalogOverlay(tx)
                ? createTransactionalCatalogView(catalog, tx.catalogOverlay, null)
                : catalog;
            if (!preViewCatalog.resolveView(schemaName, ast.viewName)) {
                viewOverlay.delete(key);
            } else {
                viewOverlay.set(key, {
                    op: 'drop',
                    schemaName,
                    viewName: ast.viewName,
                    ifExists: Boolean(ast.ifExists)
                });
            }
            tx.viewOverlayVersion = (tx.viewOverlayVersion ?? 0) + 1;
            return `{"status":"ok"}\0`;
        }

        return await commitMutex.runExclusive(async () => {
            const { skip, schemaName } = resolveDropTarget(null, catalog);
            if (!skip) {
                const schema = catalog.getSchema(schemaName);
                const existingView = catalog.resolveView(schemaName, ast.viewName);
                if (existingView) {
                    if (
                        !isObjectOwner(databaseManager, currentUser, existingView.owner) &&
                        !isObjectOwner(databaseManager, currentUser, schema?.owner)
                    ) {
                        throw new ValidationError(`must be owner of view ${ast.viewName}`, '42501');
                    }
                }
                await catalog.dropView(ast.viewName, ast.ifExists, schemaName);
            }
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'CREATE_SEQUENCE_STATEMENT') {
        const resolveOwnedBy = (targetCatalog, seqSchema, ownedBy) => {
            if (!ownedBy) return null;
            const ownerSchema = ownedBy.schema || seqSchema;
            if (ownerSchema !== seqSchema) {
                throw new ValidationError('sequence must be in same schema as table it is linked to', '0A000');
            }
            const tbl = targetCatalog.resolveTable(ownerSchema, ownedBy.table);
            if (!tbl) {
                throw new ValidationError(`relation "${ownedBy.table}" does not exist`, '42P01');
            }
            if (!tbl.getColumn(ownedBy.column)) {
                throw new ValidationError(`column "${ownedBy.column}" of relation "${ownedBy.table}" does not exist`, '42703');
            }
            return { schema: ownerSchema, table: ownedBy.table, column: ownedBy.column };
        };

        const prepareCreateSeq = (targetCatalog) => {
            let targetSchema = ast.schemaName;
            if (!targetSchema) {
                targetSchema = searchPath.find(s => !s.startsWith('rel_') && s !== 'pg_catalog' && s !== 'information_schema' && targetCatalog.getSchema(s));
                if (!targetSchema) {
                    throw new ValidationError('No schema has been selected to create in', '3F000');
                }
            }
            assertWritableSchema(targetSchema);
            const schema = targetCatalog.getSchema(targetSchema);
            if (!schema) {
                throw new ValidationError(`Schema ${targetSchema} doesn't exist`, '3F000');
            }
            assertSchemaPrivilege(databaseManager, schema, currentUser, 'CREATE');
            if (schema.tables.has(ast.sequenceName) || schema.views.has(ast.sequenceName)) {
                if (ast.ifNotExists) return { skip: true };
                throw new ValidationError(`relation "${ast.sequenceName}" already exists`, '42P07');
            }
            const existingSeq = targetCatalog.resolveSequence?.(targetSchema, ast.sequenceName);
            if (existingSeq) {
                if (ast.ifNotExists) return { skip: true };
                throw new ValidationError(`relation "${ast.sequenceName}" already exists`, '42P07');
            }
            const ownedBy = resolveOwnedBy(targetCatalog, targetSchema, ast.options?.ownedBy);
            const seqOpts = { ...(ast.options || {}), ownedBy, owner: currentUser };
            return { skip: false, targetSchema, seqOpts };
        };

        const tx = session?.transaction || null;
        if (tx) {
            const prep = prepareCreateSeq(effectiveCatalog);
            if (!prep.skip) {
                const overlay = ensureCatalogOverlay(tx);
                const key = `${prep.targetSchema}.${ast.sequenceName}`;
                const seqRec = buildSequenceRecord(prep.targetSchema, ast.sequenceName, prep.seqOpts);
                overlay.sequences.set(key, seqRec);
                overlay.ops.push({
                    type: 'CREATE_SEQUENCE',
                    schemaName: prep.targetSchema,
                    seqName: ast.sequenceName,
                    edit: serializeSequenceEdit('CREATE_SEQUENCE', prep.targetSchema, ast.sequenceName, seqRec)
                });
                bumpCatalogOverlayVersion(overlay);
            }
            return `{"status":"ok"}\0`;
        }

        return await commitMutex.runExclusive(async () => {
            const prep = prepareCreateSeq(catalog);
            if (!prep.skip) {
                await catalog.createSequence({
                    schema: prep.targetSchema,
                    name: ast.sequenceName,
                    ifNotExists: Boolean(ast.ifNotExists),
                    ...prep.seqOpts
                });
            }
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'ALTER_SEQUENCE_STATEMENT') {
        const resolveOwnedBy = (targetCatalog, seqSchema, ownedBy) => {
            if (!ownedBy) return null;
            const ownerSchema = ownedBy.schema || seqSchema;
            if (ownerSchema !== seqSchema) {
                throw new ValidationError('sequence must be in same schema as table it is linked to', '0A000');
            }
            const tbl = targetCatalog.resolveTable(ownerSchema, ownedBy.table);
            if (!tbl) {
                throw new ValidationError(`relation "${ownedBy.table}" does not exist`, '42P01');
            }
            if (!tbl.getColumn(ownedBy.column)) {
                throw new ValidationError(`column "${ownedBy.column}" of relation "${ownedBy.table}" does not exist`, '42703');
            }
            return { schema: ownerSchema, table: ownedBy.table, column: ownedBy.column };
        };

        const prepareAlterSeq = (targetCatalog) => {
            let targetSchema = ast.schemaName;
            let resolved = null;
            if (targetSchema) {
                resolved = targetCatalog.resolveSequence?.(targetSchema, ast.sequenceName)
                    ?? (targetCatalog.sequences?.has(`${targetSchema}.${ast.sequenceName}`)
                        ? { key: `${targetSchema}.${ast.sequenceName}`, seq: targetCatalog.sequences.get(`${targetSchema}.${ast.sequenceName}`) }
                        : null);
            } else {
                const bySp = targetCatalog.resolveSequenceBySearchPath?.(ast.sequenceName, searchPath);
                if (bySp) {
                    targetSchema = bySp.schema;
                    resolved = bySp;
                }
            }
            if (!resolved || !resolved.seq) {
                if (ast.ifExists) return { skip: true };
                throw new ValidationError(`relation "${ast.sequenceName}" does not exist`, '42P01');
            }
            targetSchema = targetSchema || resolved.seq.schema || 'public';
            assertWritableSchema(targetSchema);
            const schema = targetCatalog.getSchema(targetSchema);
            if (schema) {
                assertSchemaPrivilege(databaseManager, schema, currentUser, 'USAGE');
            }
            const seqOwner = resolved.seq.owner || schema?.owner || 'postgres';
            if (!isObjectOwner(databaseManager, currentUser, seqOwner) && !isObjectOwner(databaseManager, currentUser, schema?.owner)) {
                throw new ValidationError(`must be owner of sequence ${ast.sequenceName}`, '42501');
            }
            const opts = { ...(ast.options || {}) };
            if (opts.hasOwnedBy) {
                opts.ownedBy = resolveOwnedBy(targetCatalog, targetSchema, opts.ownedBy);
            }
            return { skip: false, targetSchema, resolved, opts };
        };

        const tx = session?.transaction || null;
        if (tx) {
            const prep = prepareAlterSeq(effectiveCatalog);
            if (!prep.skip) {
                const overlay = ensureCatalogOverlay(tx);
                const updated = alterSequenceRecord(prep.resolved.seq, prep.opts);
                overlay.sequences.set(prep.resolved.key, updated);
                overlay.ops.push({
                    type: 'ALTER_SEQUENCE',
                    schemaName: prep.targetSchema,
                    seqName: ast.sequenceName,
                    edit: serializeSequenceEdit('ALTER_SEQUENCE', prep.targetSchema, ast.sequenceName, updated)
                });
                bumpCatalogOverlayVersion(overlay);
            }
            return `{"status":"ok"}\0`;
        }

        return await commitMutex.runExclusive(async () => {
            const prep = prepareAlterSeq(catalog);
            if (!prep.skip) {
                await catalog.alterSequence(prep.targetSchema, ast.sequenceName, prep.opts, Boolean(ast.ifExists));
            }
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'DROP_SEQUENCE_STATEMENT') {
        const prepareDropSeq = (targetCatalog) => {
            const items = [];
            for (const target of ast.targets) {
                let targetSchema = target.schemaName;
                let resolved = null;
                if (targetSchema) {
                    const key = `${targetSchema}.${target.sequenceName}`;
                    const seq = targetCatalog.sequences?.get?.(key);
                    if (seq && !seq.dropped) resolved = { key, seq };
                } else {
                    const bySp = targetCatalog.resolveSequenceBySearchPath?.(target.sequenceName, searchPath);
                    if (bySp) {
                        targetSchema = bySp.schema;
                        resolved = bySp;
                    }
                }
                if (!resolved || !resolved.seq) {
                    if (ast.ifExists) continue;
                    throw new ValidationError(`sequence "${target.sequenceName}" does not exist`, '42P01');
                }
                targetSchema = targetSchema || resolved.seq.schema || 'public';
                assertWritableSchema(targetSchema);
                const schema = targetCatalog.getSchema(targetSchema);
                if (schema && !hasSchemaPrivilege(databaseManager, schema, currentUser, 'USAGE')) {
                    throw new ValidationError(`permission denied for schema ${targetSchema}`, '42501');
                }
                const seqOwner = resolved.seq.owner || schema?.owner || 'postgres';
                if (!isObjectOwner(databaseManager, currentUser, seqOwner) && !isObjectOwner(databaseManager, currentUser, schema?.owner)) {
                    throw new ValidationError(`must be owner of sequence ${target.sequenceName}`, '42501');
                }
                if (resolved.seq.ownedBy && !ast.cascade) {
                    const ownerSchema = resolved.seq.ownedBy.schema ?? 'public';
                    const ownerTable = targetCatalog.resolveTable(ownerSchema, resolved.seq.ownedBy.table);
                    if (ownerTable && ownerTable.getColumn(resolved.seq.ownedBy.column)) {
                        throw new ValidationError(
                            `cannot drop sequence ${target.sequenceName} because column ${resolved.seq.ownedBy.table}.${resolved.seq.ownedBy.column} requires it`,
                            '2BP01'
                        );
                    }
                }
                items.push({ schemaName: targetSchema, seqName: target.sequenceName, key: resolved.key });
            }
            return items;
        };

        const tx = session?.transaction || null;
        if (tx) {
            const items = prepareDropSeq(effectiveCatalog);
            if (items.length > 0) {
                const overlay = ensureCatalogOverlay(tx);
                for (const item of items) {
                    overlay.sequences.set(item.key, { dropped: true });
                    overlay.ops.push({
                        type: 'DROP_SEQUENCE',
                        schemaName: item.schemaName,
                        seqName: item.seqName
                    });
                }
                bumpCatalogOverlayVersion(overlay);
            }
            return `{"status":"ok"}\0`;
        }

        return await commitMutex.runExclusive(async () => {
            const items = prepareDropSeq(catalog);
            for (const item of items) {
                // eslint-disable-next-line no-await-in-loop
                await catalog.dropSequence(item.schemaName, item.seqName, Boolean(ast.ifExists), Boolean(ast.cascade));
            }
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'CREATE_TYPE_STATEMENT') {
        const prepareCreateType = (targetCatalog) => {
            let targetSchema = ast.schemaName;
            if (!targetSchema) {
                targetSchema = searchPath.find(s => !s.startsWith('rel_') && s !== 'pg_catalog' && s !== 'information_schema' && targetCatalog.getSchema(s));
                if (!targetSchema) {
                    throw new ValidationError('No schema has been selected to create in', '3F000');
                }
            }
            assertWritableSchema(targetSchema);
            const schema = targetCatalog.getSchema(targetSchema);
            if (!schema) {
                throw new ValidationError(`Schema ${targetSchema} doesn't exist`, '3F000');
            }
            assertSchemaPrivilege(databaseManager, schema, currentUser, 'CREATE');
            const existingType = targetCatalog.getEnumType?.(targetSchema, ast.typeName);
            if (existingType || schema.tables.has(ast.typeName) || schema.views.has(ast.typeName)) {
                if (ast.ifNotExists && existingType) {
                    return { skip: true };
                }
                throw new ValidationError(`type "${ast.typeName}" already exists`, '42710');
            }
            const typeRec = buildEnumTypeRecord(targetSchema, ast.typeName, ast.labels || [], { owner: currentUser });
            return { skip: false, targetSchema, typeRec };
        };

        const tx = session?.transaction || null;
        if (tx) {
            const prep = prepareCreateType(effectiveCatalog);
            if (!prep.skip) {
                const overlay = ensureCatalogOverlay(tx);
                const key = `${prep.targetSchema}.${ast.typeName}`;
                overlay.types.set(key, prep.typeRec);
                overlay.ops.push({
                    type: 'CREATE_TYPE',
                    schemaName: prep.targetSchema,
                    typeName: ast.typeName,
                    edit: {
                        type: 'CREATE_TYPE',
                        schema: prep.targetSchema,
                        name: ast.typeName,
                        kind: 'enum',
                        labels: [...prep.typeRec.labels],
                        owner: prep.typeRec.owner
                    }
                });
                bumpCatalogOverlayVersion(overlay);
            }
            return `{"status":"ok"}\0`;
        }

        return await commitMutex.runExclusive(async () => {
            const prep = prepareCreateType(catalog);
            if (!prep.skip) {
                await catalog.createEnumType({
                    schema: prep.targetSchema,
                    name: ast.typeName,
                    labels: [...prep.typeRec.labels],
                    owner: currentUser,
                    ifNotExists: Boolean(ast.ifNotExists)
                });
            }
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'DROP_TYPE_STATEMENT') {
        const findDependentsInCatalog = (targetCatalog, schemaName, typeName) => {
            const canonical = `${schemaName}.${typeName}`.toLowerCase();
            const canonicalArr = `${canonical}[]`;
            const deps = [];
            for (const s of targetCatalog.schemas.values()) {
                if (s.isVirtual) continue;
                for (const tbl of s.tables.values()) {
                    for (const col of tbl.columns || []) {
                        const dt = String(col.dataType || '').toLowerCase();
                        if (dt === canonical || dt === canonicalArr) {
                            deps.push({ kind: 'table', schema: s.name, name: tbl.name, column: col.name });
                        }
                    }
                }
                for (const view of (s.views?.values() || [])) {
                    for (const col of view.columns || []) {
                        const dt = String(col.dataType || '').toLowerCase();
                        if (dt === canonical || dt === canonicalArr) {
                            deps.push({ kind: 'view', schema: s.name, name: view.name, column: col.name });
                        }
                    }
                }
            }
            return deps;
        };

        const prepareDropTypes = (targetCatalog) => {
            const items = [];
            for (const target of ast.targets) {
                let targetSchema = target.schemaName;
                let resolved = null;
                if (targetSchema) {
                    resolved = targetCatalog.getEnumType?.(targetSchema, target.typeName) ?? null;
                } else {
                    const found = targetCatalog.resolveEnumType?.(target.typeName, searchPath);
                    if (found) {
                        targetSchema = found.schema;
                        resolved = found;
                    }
                }
                if (!resolved) {
                    if (ast.ifExists) continue;
                    throw new ValidationError(`type "${target.typeName}" does not exist`, '42704');
                }
                targetSchema = targetSchema || resolved.schema || 'public';
                assertWritableSchema(targetSchema);
                const schema = targetCatalog.getSchema(targetSchema);
                if (schema && !hasSchemaPrivilege(databaseManager, schema, currentUser, 'USAGE')) {
                    throw new ValidationError(`permission denied for schema ${targetSchema}`, '42501');
                }
                if (!isObjectOwner(databaseManager, currentUser, resolved.owner) && !isObjectOwner(databaseManager, currentUser, schema?.owner)) {
                    throw new ValidationError(`must be owner of type ${target.typeName}`, '42501');
                }
                const deps = findDependentsInCatalog(targetCatalog, targetSchema, target.typeName);
                if (!ast.cascade && deps.length > 0) {
                    throw new ValidationError(
                        `cannot drop type ${target.typeName} because ${deps[0].kind} ${deps[0].name} column ${deps[0].column} depends on it`,
                        '2BP01'
                    );
                }
                if (ast.cascade && deps.length > 0) {
                    throw new ValidationError(
                        `cannot drop type ${target.typeName} because ${deps[0].kind} ${deps[0].name} column ${deps[0].column} depends on it`,
                        '2BP01'
                    );
                }
                items.push({ schemaName: targetSchema, typeName: target.typeName, key: `${targetSchema}.${target.typeName}` });
            }
            return items;
        };

        const tx = session?.transaction || null;
        if (tx) {
            const items = prepareDropTypes(effectiveCatalog);
            if (items.length > 0) {
                const overlay = ensureCatalogOverlay(tx);
                for (const item of items) {
                    overlay.types.set(item.key, { dropped: true });
                    overlay.ops.push({
                        type: 'DROP_TYPE',
                        schemaName: item.schemaName,
                        typeName: item.typeName
                    });
                }
                bumpCatalogOverlayVersion(overlay);
            }
            return `{"status":"ok"}\0`;
        }

        return await commitMutex.runExclusive(async () => {
            const items = prepareDropTypes(catalog);
            for (const item of items) {
                // eslint-disable-next-line no-await-in-loop
                await catalog.dropEnumType(item.schemaName, item.typeName, Boolean(ast.ifExists), Boolean(ast.cascade));
            }
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'ALTER_TABLE_STATEMENT') {
        const actions = Array.isArray(ast.actions) && ast.actions.length > 0
            ? ast.actions
            : [{ type: ast.action, owner: ast.owner, columns: ast.columns, constraintName: ast.constraintName, constraint: ast.constraint }];

        const alterAccessControl = {
            assertSchemaPrivilege,
            assertRelationPrivilege,
            isSuperuser,
            isMemberOf
        };

        const buildAlterLockRequests = (targetCatalog) => {
            const resolved = resolveTableWithSchema(targetCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
            if (!resolved) {
                if (ast.ifExists) {
                    if (ast.schemaName) {
                        assertWritableSchema(ast.schemaName);
                    }
                    return null;
                }
                const displayName = ast.schemaName ? `${ast.schemaName}.${ast.tableName}` : ast.tableName;
                throw new ValidationError(`Table ${displayName} doesn't exist`, '42P01');
            }
            const { schema: schemaName, table } = resolved;
            assertWritableSchema(schemaName);
            assertObjectOwner(databaseManager, currentUser, table.owner, 'table', table.name);

            if (actions.length === 1 && actions[0].type === 'ADD_FOREIGN_KEY') {
                const [resolvedFk] = validateAndResolveForeignKeys({
                    catalog: targetCatalog,
                    targetSchema: schemaName,
                    tableName: table.name,
                    columns: table.columns,
                    primaryKeyColumns: table.getPrimaryKeyColumns(),
                    uniqueConstraints: targetCatalog.getIndexesForTable(table.name, schemaName)
                        .filter(i => i.unique)
                        .map(i => ({ columns: i.columns })),
                    foreignKeys: [actions[0].constraint],
                    searchPath
                });
                return [
                    { schemaName, tableName: table.name, mode: 'SHARE' },
                    { schemaName: resolvedFk.refSchema, tableName: resolvedFk.refTable, mode: 'SHARE' }
                ];
            }

            const lockMap = new Map();
            const addLock = (s, t, mode) => {
                const k = `${s}.${t}`;
                if (!lockMap.has(k) || mode === 'ACCESS EXCLUSIVE') {
                    lockMap.set(k, { schemaName: s, tableName: t, mode });
                }
            };
            addLock(schemaName, table.name, 'ACCESS EXCLUSIVE');

            for (const act of actions) {
                if (act.type === 'ADD_FOREIGN_KEY' && act.constraint?.refTable) {
                    const refRes = resolveTableWithSchema(targetCatalog, act.constraint.refSchema || null, act.constraint.refTable, searchPath, currentUser);
                    if (refRes) {
                        addLock(refRes.schema, refRes.table.name, 'SHARE');
                    }
                } else if (act.type === 'ADD_COLUMN' && Array.isArray(act.foreignKeys)) {
                    for (const fk of act.foreignKeys) {
                        if (!fk?.refTable) continue;
                        const refRes = resolveTableWithSchema(targetCatalog, fk.refSchema || null, fk.refTable, searchPath, currentUser);
                        if (refRes) {
                            addLock(refRes.schema, refRes.table.name, 'SHARE');
                        }
                    }
                } else if (act.type === 'RENAME_TABLE' || act.type === 'RENAME_COLUMN') {
                    const dependents = ForeignKeyManager.findReferencingForeignKeys(
                        targetCatalog, schemaName, table.name, { excludeSelf: true }
                    );
                    for (const dep of dependents) {
                        addLock(dep.childSchema, dep.childTable.name, 'ACCESS EXCLUSIVE');
                    }
                } else if (act.type === 'DROP_COLUMN' && act.cascade) {
                    const deps = findColumnDependencies(targetCatalog, schemaName, table, act.columnName);
                    for (const dep of deps.incomingFks) {
                        addLock(dep.childSchema, dep.childTable.name, 'ACCESS EXCLUSIVE');
                    }
                } else if (act.type === 'DROP_CONSTRAINT' && act.cascade) {
                    const found = findConstraintByName(table, act.constraintName);
                    if (found && (found.type === 'PRIMARY_KEY' || found.type === 'UNIQUE')) {
                        const cols = found.type === 'PRIMARY_KEY' ? table.getPrimaryKeyColumns() : [...found.constraint.columns];
                        const depFks = findDependentFksForUniqueOrPk(
                            targetCatalog, schemaName, table, cols, found.type, act.constraintName
                        );
                        for (const dep of depFks) {
                            addLock(dep.childSchema, dep.childTable.name, 'ACCESS EXCLUSIVE');
                        }
                    }
                }
            }

            return [...lockMap.values()];
        };

        if (session && session.transaction) {
            const tx = session.transaction;
            const lockRequests = buildAlterLockRequests(effectiveCatalog);
            if (lockRequests === null) {
                return `{"status":"ok"}\0`;
            }
            return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async () => {
                const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                if (!resolved) {
                    if (ast.ifExists) {
                        return `{"status":"ok"}\0`;
                    }
                    const displayName = ast.schemaName ? `${ast.schemaName}.${ast.tableName}` : ast.tableName;
                    throw new ValidationError(`Table ${displayName} doesn't exist`, '42P01');
                }
                const { schema: schemaName, table } = resolved;
                assertWritableSchema(schemaName);
                assertObjectOwner(databaseManager, currentUser, table.owner, 'table', table.name);

                const prevWriteOverlay = cloneWriteOverlay(tx.writeOverlay);
                const prevCatalogOverlay = tx.catalogOverlay ? cloneCatalogOverlay(tx.catalogOverlay) : null;
                const prevViewOverlay = tx.viewOverlay ? new Map(tx.viewOverlay) : null;
                const ov = ensureCatalogOverlay(tx);
                if (!tx.viewOverlay) {
                    tx.viewOverlay = new Map();
                }

                try {
                    await withStatementSnapshot(txManager, session, async (readTs) => {
                        await applyAlterTableActionsToOverlay({
                            actions,
                            schemaName,
                            tableName: table.name,
                            baseCatalog: catalog,
                            catalogOverlay: ov,
                            viewOverlay: tx.viewOverlay,
                            writeOverlay: tx.writeOverlay,
                            lsm,
                            readTs,
                            searchPath,
                            session,
                            currentUser,
                            databaseManager,
                            accessControl: alterAccessControl
                        });
                    });
                    tx.viewOverlayVersion = (tx.viewOverlayVersion ?? 0) + 1;
                    return `{"status":"ok"}\0`;
                } catch (err) {
                    // Multi-action ALTER TABLE must remain statement-atomic inside a transaction
                    tx.writeOverlay = prevWriteOverlay;
                    tx.catalogOverlay = prevCatalogOverlay;
                    tx.viewOverlay = prevViewOverlay;
                    tx._cachedCatalogView = null;
                    throw err;
                }
            });
        }

        const lockRequests = buildAlterLockRequests(catalog);
        if (lockRequests === null) {
            return `{"status":"ok"}\0`;
        }
        return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async () => {
            return await commitMutex.runExclusive(async () => {
                const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                if (!resolved) {
                    if (ast.ifExists) {
                        return `{"status":"ok"}\0`;
                    }
                    const displayName = ast.schemaName ? `${ast.schemaName}.${ast.tableName}` : ast.tableName;
                    throw new ValidationError(`Table ${displayName} doesn't exist`, '42P01');
                }
                const { schema: schemaName, table } = resolved;
                assertWritableSchema(schemaName);
                assertObjectOwner(databaseManager, currentUser, table.owner, 'table', table.name);

                // Preserve dedicated crash-recoverable BEGIN_ALTER_PK fast path for standalone ADD PRIMARY KEY
                if (actions.length === 1 && actions[0].type === 'ADD_PRIMARY_KEY') {
                    const pkAction = actions[0];
                    if (pkAction.constraintName) {
                        const conflict =
                            (table.foreignKeys || []).some(fk => fk.name === pkAction.constraintName) ||
                            (table.checkConstraints || []).some(cc => cc.name === pkAction.constraintName);
                        if (conflict) {
                            throw new ValidationError(
                                `constraint "${pkAction.constraintName}" for relation "${table.name}" already exists`,
                                '42710'
                            );
                        }
                    }
                    await migrateTablePrimaryKey({
                        catalog,
                        lsm,
                        indexManager,
                        unifiedWal,
                        txManager,
                        schemaName,
                        table,
                        pkColumns: pkAction.columns,
                        constraintName: pkAction.constraintName,
                        session
                    });
                    return `{"status":"ok"}\0`;
                }

                const scratchCatalogOverlay = createEmptyCatalogOverlay();
                const scratchViewOverlay = new Map();
                const scratchWriteOverlay = new Map();
                const baseReadTs = txManager.lastCommittedTs;

                await applyAlterTableActionsToOverlay({
                    actions,
                    schemaName,
                    tableName: table.name,
                    baseCatalog: catalog,
                    catalogOverlay: scratchCatalogOverlay,
                    viewOverlay: scratchViewOverlay,
                    writeOverlay: scratchWriteOverlay,
                    lsm,
                    readTs: baseReadTs,
                    searchPath,
                    session,
                    currentUser,
                    databaseManager,
                    accessControl: alterAccessControl
                });

                if (scratchCatalogOverlay.ops.length === 0 && scratchViewOverlay.size === 0) {
                    return `{"status":"ok"}\0`;
                }

                const { postDdlCatalog, resolvedOpFks } = await validateCatalogOpsForCommit({
                    catalog,
                    catalogOverlay: scratchCatalogOverlay,
                    viewOverlay: scratchViewOverlay,
                    writeOverlay: scratchWriteOverlay,
                    lsm,
                    searchPath,
                    readTs: baseReadTs
                });

                const hiddenTables = getHiddenCommittedTables(scratchCatalogOverlay);
                const effectiveCommitLsm = hiddenTables.size > 0
                    ? createOverlayFilteredLsm(lsm, hiddenTables)
                    : lsm;

                const alterPkCommitTsByOp = new Map();
                for (let opIdx = 0; opIdx < scratchCatalogOverlay.ops.length; opIdx++) {
                    const op = scratchCatalogOverlay.ops[opIdx];
                    if (op.type === 'ALTER_TABLE_ADD_PK') {
                        const qKey = `${op.schemaName}.${op.tableName}`;
                        if (
                            !op.skipPkMigration &&
                            !scratchCatalogOverlay.rewrittenCommittedTables.has(qKey) &&
                            catalog.resolveTable(op.schemaName, op.tableName)
                        ) {
                            // eslint-disable-next-line no-await-in-loop
                            alterPkCommitTsByOp.set(opIdx, await txManager.allocateCommitTs());
                        }
                    }
                }

                const hasRowWrites = scratchWriteOverlay.size > 0;
                const hasRewrittenTables = scratchCatalogOverlay.rewrittenCommittedTables.size > 0;
                const hasAlteredIndexes = [...scratchCatalogOverlay.indexes.values()].some(e => e.op === 'alter' && e.descriptor);
                const needsDmlCommitTs = hasRowWrites || hasRewrittenTables || hasAlteredIndexes;
                const dmlCommitTs = needsDmlCommitTs ? await txManager.allocateCommitTs() : null;

                const nonCollidingIndexes = [];
                const collidingIndexes = [];
                for (const entry of scratchCatalogOverlay.indexes.values()) {
                    if (entry.op !== 'create' || !entry.descriptor) continue;
                    const indexDef = {
                        ...entry.descriptor.toJSON(),
                        isUncommitted: false
                    };
                    const idxSchema = indexDef.schema ?? 'public';
                    if (catalog.resolveIndex(idxSchema, indexDef.name)) {
                        collidingIndexes.push({ indexDef });
                    } else {
                        // eslint-disable-next-line no-await-in-loop
                        const idxCommitTs = await txManager.allocateCommitTs();
                        nonCollidingIndexes.push({ indexDef, commitTs: idxCommitTs });
                    }
                }

                const allocatedTsList = [];
                for (const pkTs of alterPkCommitTsByOp.values()) allocatedTsList.push(pkTs);
                if (dmlCommitTs !== null) allocatedTsList.push(dmlCommitTs);
                for (const { commitTs: idxTs } of nonCollidingIndexes) allocatedTsList.push(idxTs);
                for (const ts of allocatedTsList) {
                    txManager.registerPendingCommit(ts);
                }

                const ephemeralTxId = txManager.allocateEphemeralTxId();
                await catalog.beginTxDdl({
                    txId: ephemeralTxId,
                    allocatedTs: allocatedTsList,
                    createdIndexes: nonCollidingIndexes.map(({ indexDef }) => ({
                        schema: indexDef.schema ?? 'public',
                        name: indexDef.name
                    }))
                });

                const migratedPkTables = new Set();
                const stagedCreatedIndexes = [];
                let txDdlCommitted = false;

                try {
                    for (const [opIdx, pkCommitTs] of alterPkCommitTsByOp.entries()) {
                        const op = scratchCatalogOverlay.ops[opIdx];
                        const liveTable = catalog.resolveTable(op.schemaName, op.tableName);
                        migratedPkTables.add(`${op.schemaName}.${op.tableName}`);
                        // eslint-disable-next-line no-await-in-loop
                        await migrateTablePrimaryKey({
                            catalog,
                            lsm: effectiveCommitLsm,
                            indexManager,
                            unifiedWal,
                            txManager,
                            schemaName: op.schemaName,
                            table: liveTable,
                            pkColumns: op.columns,
                            constraintName: op.constraintName,
                            deferCatalogCommit: true,
                            allocatedCommitTs: pkCommitTs
                        });
                    }

                    const statDeltas = new Map();
                    if (needsDmlCommitTs) {
                        const lsmBatches = new Map();
                        const primaryPuts = [];
                        for (const [key, entry] of scratchWriteOverlay.entries()) {
                            if (entry.type === 'put') {
                                primaryPuts.push({
                                    type: 'put',
                                    key: encodeVersionedKey(key, dmlCommitTs),
                                    value: toStorageRow(entry.row)
                                });
                                const qTbl = `${entry.schemaName}.${entry.tableName}`;
                                statDeltas.set(qTbl, (statDeltas.get(qTbl) ?? 0) + 1);
                            }
                        }
                        if (primaryPuts.length > 0) {
                            lsmBatches.set('primary', primaryPuts);
                        }

                        await appendRewrittenStorageAndIndexSyncBatches({
                            lsmBatches,
                            statDeltas,
                            dmlCommitTs,
                            baseReadTs,
                            postDdlCatalog,
                            catalogOverlay: scratchCatalogOverlay,
                            overlay: scratchWriteOverlay,
                            lsm,
                            effectiveCommitLsm,
                            indexManager,
                            droppedCommittedTables: new Set()
                        });

                        if (lsmBatches.size > 0) {
                            await unifiedWal.multiLSMBatch(lsmBatches, {
                                syncCommitMode: gucs.getOrNull('synchronous_commit')
                            });
                        }
                    }

                    const renamedFinalKeys = new Set();
                    if (scratchCatalogOverlay.rewrittenCommittedTables.size > 0) {
                        const rMap = new Map();
                        for (const op of scratchCatalogOverlay.ops) {
                            if (op.type === 'ALTER_RENAME_TABLE') {
                                rMap.set(`${op.schemaName}.${op.oldName}`, `${op.schemaName}.${op.newName}`);
                            }
                        }
                        for (const origKey of scratchCatalogOverlay.rewrittenCommittedTables) {
                            let cur = origKey;
                            const seen = new Set();
                            while (rMap.has(cur) && !seen.has(cur)) {
                                seen.add(cur);
                                cur = rMap.get(cur);
                            }
                            renamedFinalKeys.add(cur);
                        }
                    }

                    for (const { indexDef, commitTs: idxCommitTs } of nonCollidingIndexes) {
                        const idxSchema = indexDef.schema ?? 'public';
                        const qTbl = `${idxSchema}.${indexDef.tableName}`;
                        const liveTable = postDdlCatalog.resolveTable(idxSchema, indexDef.tableName);
                        if (!liveTable) continue;
                        const skipDiskScan =
                            scratchCatalogOverlay.rewrittenCommittedTables.has(qTbl) ||
                            renamedFinalKeys.has(qTbl);
                        const usePkForDiskRows = migratedPkTables.has(qTbl);
                        // eslint-disable-next-line no-await-in-loop
                        const index = await indexManager.createIndex(indexDef, liveTable, lsm, {
                            readTs: baseReadTs,
                            commitTs: idxCommitTs,
                            writeOverlay: hasRowWrites ? scratchWriteOverlay : null,
                            skipDiskScan,
                            usePkForDiskRows,
                            session
                        });
                        stagedCreatedIndexes.push({ indexDef, index, commitTs: idxCommitTs });
                    }

                    const catalogEdits = [];
                    const pendingIndexCleanup = [];
                    const activeIndexDropState = new Set();

                    for (let opIdx = 0; opIdx < scratchCatalogOverlay.ops.length; opIdx++) {
                        const op = scratchCatalogOverlay.ops[opIdx];
                        if (op.type === 'ALTER_TABLE_OWNER') {
                            catalogEdits.push({
                                type: 'ALTER_TABLE_OWNER',
                                schema: op.schemaName,
                                name: op.tableName,
                                owner: op.owner
                            });
                        } else if (op.type === 'ALTER_TABLE_ADD_PK') {
                            const pkCols = [...op.columns];
                            catalogEdits.push({
                                type: 'UPDATE_TABLE_CONSTRAINTS',
                                schema: op.schemaName,
                                name: op.tableName,
                                primaryKey: pkCols.length === 1 ? pkCols[0] : null,
                                primaryKeyColumns: pkCols,
                                primaryKeyConstraintName: op.constraintName || `${op.tableName}_pkey`
                            });
                        } else if (op.type === 'ALTER_TABLE_ADD_FK') {
                            catalogEdits.push({
                                type: 'ALTER_ADD_CONSTRAINT',
                                schema: op.schemaName,
                                name: op.tableName,
                                constraintType: 'FOREIGN_KEY',
                                constraint: resolvedOpFks.get(opIdx)
                            });
                        } else if (op.type === 'ALTER_ADD_COLUMN') {
                            catalogEdits.push({
                                type: 'ALTER_ADD_COLUMN',
                                schema: op.schemaName,
                                name: op.tableName,
                                column: op.column
                            });
                        } else if (op.type === 'ALTER_DROP_COLUMN') {
                            catalogEdits.push({
                                type: 'ALTER_DROP_COLUMN',
                                schema: op.schemaName,
                                name: op.tableName,
                                columnName: op.columnName
                            });
                        } else if (op.type === 'ALTER_COLUMN_TYPE') {
                            catalogEdits.push({
                                type: 'ALTER_COLUMN_TYPE',
                                schema: op.schemaName,
                                name: op.tableName,
                                columnName: op.columnName,
                                column: op.column
                            });
                        } else if (op.type === 'ALTER_COLUMN_DEFAULT') {
                            catalogEdits.push({
                                type: 'ALTER_COLUMN_DEFAULT',
                                schema: op.schemaName,
                                name: op.tableName,
                                columnName: op.columnName,
                                hasDefault: op.hasDefault,
                                defaultExpr: op.defaultExpr
                            });
                        } else if (op.type === 'ALTER_COLUMN_NOT_NULL') {
                            catalogEdits.push({
                                type: 'ALTER_COLUMN_NOT_NULL',
                                schema: op.schemaName,
                                name: op.tableName,
                                columnName: op.columnName,
                                notNull: op.notNull
                            });
                        } else if (op.type === 'ALTER_RENAME_COLUMN') {
                            catalogEdits.push({
                                type: 'ALTER_RENAME_COLUMN',
                                schema: op.schemaName,
                                name: op.tableName,
                                oldColumnName: op.oldColumnName,
                                newColumnName: op.newColumnName
                            });
                        } else if (op.type === 'ALTER_RENAME_TABLE') {
                            catalogEdits.push({
                                type: 'ALTER_RENAME_TABLE',
                                schema: op.schemaName,
                                oldName: op.oldName,
                                newName: op.newName
                            });
                        } else if (op.type === 'ALTER_ADD_CONSTRAINT') {
                            catalogEdits.push({
                                type: 'ALTER_ADD_CONSTRAINT',
                                schema: op.schemaName,
                                name: op.tableName,
                                constraintType: op.constraintType,
                                constraint: op.constraint
                            });
                        } else if (op.type === 'ALTER_DROP_CONSTRAINT') {
                            catalogEdits.push({
                                type: 'ALTER_DROP_CONSTRAINT',
                                schema: op.schemaName,
                                name: op.tableName,
                                constraintName: op.constraintName,
                                constraintType: op.constraintType
                            });
                        } else if (op.type === 'DROP_INDEX') {
                            const iKey = `${op.schemaName}.${op.indexName}`;
                            if (catalog.resolveIndex(op.schemaName, op.indexName) && !activeIndexDropState.has(iKey)) {
                                catalogEdits.push({
                                    type: 'DROP_INDEX',
                                    schema: op.schemaName,
                                    name: op.indexName
                                });
                                const recreatedSameName = collidingIndexes.some(
                                    c => (c.indexDef.schema ?? 'public') === op.schemaName && c.indexDef.name === op.indexName
                                );
                                if (!recreatedSameName) {
                                    catalogEdits.push({
                                        type: 'BEGIN_DROP_INDEX',
                                        schema: op.schemaName,
                                        name: op.indexName
                                    });
                                    pendingIndexCleanup.push({ schemaName: op.schemaName, indexName: op.indexName });
                                }
                                activeIndexDropState.add(iKey);
                            }
                        }
                    }

                    for (const { indexDef, commitTs: idxCommitTs } of stagedCreatedIndexes) {
                        catalogEdits.push({
                            type: 'CREATE_INDEX',
                            schema: indexDef.schema ?? 'public',
                            index: indexDef,
                            ...(Number.isSafeInteger(idxCommitTs) && idxCommitTs > 0 ? { commitTs: idxCommitTs } : {})
                        });
                    }
                    for (const { indexDef } of collidingIndexes) {
                        catalogEdits.push({
                            type: 'BEGIN_CREATE_INDEX',
                            schema: indexDef.schema ?? 'public',
                            name: indexDef.name,
                            indexDef
                        });
                    }
                    for (const [seqKey, seqState] of scratchCatalogOverlay.sequences.entries()) {
                        const dotIdx = seqKey.indexOf('.');
                        const seqSchema = dotIdx !== -1 ? seqKey.slice(0, dotIdx) : 'public';
                        if (postDdlCatalog.resolveSequenceKey(seqKey, [seqSchema])) {
                            catalogEdits.push({
                                type: 'SET_SEQUENCE',
                                name: seqKey,
                                value: seqState.value.toString(),
                                isCalled: Boolean(seqState.isCalled)
                            });
                        }
                    }
                    for (const vEntry of scratchViewOverlay.values()) {
                        if (vEntry.op === 'drop') {
                            catalogEdits.push({
                                type: 'DROP_VIEW',
                                schema: vEntry.schemaName,
                                name: vEntry.viewName
                            });
                        }
                    }

                    await catalog.commitTxDdlEdits(ephemeralTxId, catalogEdits);
                    txDdlCommitted = true;

                    for (const op of scratchCatalogOverlay.ops) {
                        if (op.type === 'ALTER_RENAME_TABLE') {
                            indexManager.renameTable(op.schemaName, op.oldName, op.newName);
                        } else if (op.type === 'ALTER_RENAME_COLUMN') {
                            indexManager.renameColumn(op.schemaName, op.tableName, op.oldColumnName, op.newColumnName);
                        }
                    }
                    for (const { indexDef, index } of stagedCreatedIndexes) {
                        unifiedWal.register(`idx:${indexDef.schema ?? 'public'}.${indexDef.name}`, index.lsm);
                    }

                    const allPublished = [...allocatedTsList].sort((a, b) => a - b);
                    for (const ts of allPublished) {
                        const replRec = databaseManager.replicationManager?.recordCommitTs(currentDbName, ts);
                        if (replRec?.flushPromise) {
                            // eslint-disable-next-line no-await-in-loop
                            await replRec.flushPromise;
                            // eslint-disable-next-line no-await-in-loop
                            await databaseManager.replicationManager.waitForSyncReplication(replRec.lsn, gucs.getOrNull('synchronous_commit'));
                        }
                        txManager.publishCommitTs(ts);
                    }

                    for (const [qualifiedName, delta] of statDeltas) {
                        if (delta !== 0) {
                            const dotIdx = qualifiedName.indexOf('.');
                            const sName = dotIdx !== -1 ? qualifiedName.slice(0, dotIdx) : 'public';
                            const tName = dotIdx !== -1 ? qualifiedName.slice(dotIdx + 1) : qualifiedName;
                            if (catalog.resolveTable(sName, tName)) {
                                catalog.updateStats(qualifiedName, delta);
                            }
                        }
                    }

                    for (const { schemaName: idxSchema, indexName } of pendingIndexCleanup) {
                        unifiedWal.unregister(`idx:${idxSchema}.${indexName}`);
                        // eslint-disable-next-line no-await-in-loop
                        await indexManager.dropIndex(indexName, true, idxSchema);
                        // eslint-disable-next-line no-await-in-loop
                        await catalog.dropIndex(indexName, true, idxSchema);
                    }

                    for (const { indexDef } of collidingIndexes) {
                        const idxSchema = indexDef.schema ?? 'public';
                        unifiedWal.unregister(`idx:${idxSchema}.${indexDef.name}`);
                        // eslint-disable-next-line no-await-in-loop
                        await indexManager.dropIndex(indexDef.name, true, idxSchema);
                        const liveTable = catalog.resolveTable(idxSchema, indexDef.tableName);
                        if (!liveTable) continue;
                        // eslint-disable-next-line no-await-in-loop
                        const cIdxTs = await txManager.allocateCommitTs();
                        // eslint-disable-next-line no-await-in-loop
                        const idxInstance = await indexManager.createIndex(indexDef, liveTable, lsm, {
                            readTs: txManager.lastCommittedTs,
                            commitTs: cIdxTs
                        });
                        unifiedWal.register(`idx:${idxSchema}.${indexDef.name}`, idxInstance.lsm);
                        // eslint-disable-next-line no-await-in-loop
                        await catalog.createIndex(indexDef, { commitTs: cIdxTs });
                        const replRec = databaseManager.replicationManager?.recordCommitTs(currentDbName, cIdxTs);
                        if (replRec?.flushPromise) {
                            // eslint-disable-next-line no-await-in-loop
                            await replRec.flushPromise;
                            // eslint-disable-next-line no-await-in-loop
                            await databaseManager.replicationManager.waitForSyncReplication(replRec.lsn, gucs.getOrNull('synchronous_commit'));
                        }
                        txManager.publishCommitTs(cIdxTs);
                    }

                    return `{"status":"ok"}\0`;
                } catch (alterErr) {
                    if (!txDdlCommitted) {
                        for (const ts of allocatedTsList) {
                            txManager.abortPendingCommit(ts);
                        }
                        await txManager.persistAbortedCommits().catch(() => {});
                        for (const { indexDef, index } of stagedCreatedIndexes) {
                            // eslint-disable-next-line no-await-in-loop
                            await index.close().catch(() => {});
                            // eslint-disable-next-line no-await-in-loop
                            await indexManager.cleanupOrphanedIndex(indexDef.name, indexDef.schema ?? 'public').catch(() => {});
                        }
                        await catalog.abortTxDdl(ephemeralTxId).catch(() => {});
                    }
                    throw alterErr;
                }
            });
        });
    } else if (ast.type === 'DROP_TABLE_EXPRESSION') {
        const ifExists = ast.expressions.some(e => e.type === 'IF_DEFINITION');
        const buildDropTableLockRequests = (targetCatalog) => {
            const resolved = resolveTableWithSchema(targetCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
            if (!resolved) {
                return [];
            }
            const reqs = [{ schemaName: resolved.schema, tableName: resolved.table.name, mode: 'ACCESS EXCLUSIVE' }];
            if (ast.cascade) {
                const dependents = ForeignKeyManager.findReferencingForeignKeys(
                    targetCatalog,
                    resolved.schema,
                    resolved.table.name,
                    { excludeSelf: true }
                );
                for (const dep of dependents) {
                    reqs.push({ schemaName: dep.childSchema, tableName: dep.childTable.name, mode: 'ACCESS EXCLUSIVE' });
                }
            }
            return reqs;
        };

        if (session && session.transaction) {
            const tx = session.transaction;
            const lockRequests = buildDropTableLockRequests(effectiveCatalog);
            return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, () => {
                const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                if (resolved) {
                    const { schema: schemaName, table } = resolved;
                    assertWritableSchema(schemaName);
                    const schemaDesc = effectiveCatalog.getSchema(schemaName);
                    if (
                        !isObjectOwner(databaseManager, currentUser, table.owner) &&
                        !isObjectOwner(databaseManager, currentUser, schemaDesc?.owner)
                    ) {
                        throw new ValidationError(`must be owner of table ${ast.tableName}`, '42501');
                    }
                    const dependents = ForeignKeyManager.findReferencingForeignKeys(
                        effectiveCatalog,
                        schemaName,
                        ast.tableName,
                        { excludeSelf: true }
                    );
                    if (dependents.length > 0 && !ast.cascade) {
                        const depNames = [...new Set(dependents.map(d => d.childTable.name))].join(', ');
                        throw new ValidationError(
                            `cannot drop table ${ast.tableName} because other objects depend on it (foreign key constraint on ${depNames})`,
                            '2BP01'
                        );
                    }

                    const ov = ensureCatalogOverlay(tx);
                    if (dependents.length > 0 && ast.cascade) {
                        const affectedChildren = new Map();
                        for (const dep of dependents) {
                            const childKey = `${dep.childSchema}.${dep.childTable.name}`;
                            if (!affectedChildren.has(childKey)) {
                                affectedChildren.set(childKey, dep);
                            }
                        }
                        for (const { childSchema, childTable } of affectedChildren.values()) {
                            const cKey = `${childSchema}.${childTable.name}`;
                            const cPrev = ov.tables.get(cKey);
                            const cCloned = cloneTableDescriptor(childTable);
                            cCloned.foreignKeys = (cCloned.foreignKeys || []).filter(
                                fk => !((fk.refSchema ?? childSchema) === schemaName && fk.refTable === ast.tableName)
                            );
                            ov.tables.set(cKey, {
                                op: cPrev?.op === 'create' ? 'create' : 'alter',
                                schemaName: childSchema,
                                tableName: childTable.name,
                                descriptor: cCloned,
                                createdInTx: Boolean(cPrev?.createdInTx)
                            });
                        }
                    }

                    for (const idx of effectiveCatalog.getIndexesForTable(ast.tableName, schemaName)) {
                        const iKey = `${schemaName}.${idx.name}`;
                        if (catalog.resolveIndex(schemaName, idx.name)) {
                            ov.indexes.set(iKey, { op: 'drop', schemaName, indexName: idx.name, descriptor: null });
                        } else {
                            ov.indexes.delete(iKey);
                        }
                    }
                    for (const col of table.columns) {
                        if (col.isSerial) {
                            ov.sequences.delete(col.sequenceName || `${schemaName}.${ast.tableName}_${col.name}_seq`);
                        }
                    }
                    purgeWriteOverlayForTable(tx.writeOverlay, schemaName, ast.tableName);
                    const qKey = `${schemaName}.${ast.tableName}`;
                    if (catalog.resolveTable(schemaName, ast.tableName)) {
                        ov.droppedCommittedTables.add(qKey);
                    }
                    ov.tables.set(qKey, {
                        op: 'drop',
                        schemaName,
                        tableName: ast.tableName,
                        descriptor: null,
                        createdInTx: false
                    });
                    ov.ops.push({
                        type: 'DROP_TABLE',
                        schemaName,
                        tableName: ast.tableName,
                        cascade: Boolean(ast.cascade),
                        ifExists
                    });
                    bumpCatalogOverlayVersion(ov);
                } else if (!ifExists) {
                    throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                }
                return `{"status":"ok"}\0`;
            });
        }
        const lockRequests = buildDropTableLockRequests(catalog);
        return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async () => {
            return await commitMutex.runExclusive(async () => {
                const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                if (resolved) {
                    const { schema: schemaName, table } = resolved;
                    assertWritableSchema(schemaName);
                    const schemaDesc = catalog.getSchema(schemaName);
                    if (
                        !isObjectOwner(databaseManager, currentUser, table.owner) &&
                        !isObjectOwner(databaseManager, currentUser, schemaDesc?.owner)
                    ) {
                        throw new ValidationError(`must be owner of table ${ast.tableName}`, '42501');
                    }

                    // Check for referencing foreign key constraints on other live tables
                    const dependents = ForeignKeyManager.findReferencingForeignKeys(
                        catalog,
                        schemaName,
                        ast.tableName,
                        { excludeSelf: true }
                    );
                    if (dependents.length > 0) {
                        if (!ast.cascade) {
                            const depNames = [...new Set(dependents.map(d => d.childTable.name))].join(', ');
                            throw new ValidationError(
                                `cannot drop table ${ast.tableName} because other objects depend on it (foreign key constraint on ${depNames})`,
                                '2BP01'
                            );
                        }
                        // DROP TABLE ... CASCADE removes referencing foreign keys from dependent child tables
                        const affectedChildren = new Map();
                        for (const dep of dependents) {
                            const childKey = `${dep.childSchema}.${dep.childTable.name}`;
                            if (!affectedChildren.has(childKey)) {
                                affectedChildren.set(childKey, {
                                    childSchema: dep.childSchema,
                                    childTable: dep.childTable
                                });
                            }
                        }
                        for (const { childSchema, childTable } of affectedChildren.values()) {
                            const remainingFks = childTable.foreignKeys.filter(
                                fk => !((fk.refSchema ?? childSchema) === schemaName && fk.refTable === ast.tableName)
                            );
                            // eslint-disable-next-line no-await-in-loop
                            await catalog.updateTableForeignKeys(childSchema, childTable.name, remainingFks);
                        }
                    }

                    const tableIndexes = catalog.getIndexesForTable(ast.tableName, schemaName);

                    await catalog.markTableDropPending(schemaName, ast.tableName, tableIndexes.map(i => i.name));

                    // Drop from catalog first for crash safety: orphaned LSM data is
                    // preferable to ghost tables (table exists but data is missing)
                    await catalog.dropTable(ast.tableName, ifExists, schemaName);

                    for (const idx of tableIndexes) {
                        unifiedWal.unregister(`idx:${schemaName}.${idx.name}`);
                        // eslint-disable-next-line no-await-in-loop
                        await indexManager.dropIndex(idx.name, true, schemaName);
                    }

                    // Then clean up row data from LSM
                    const { startKey, endKey } = buildRowScanRange(ast.tableName, schemaName);
                    await deleteLsmKeysByRange(startKey, endKey);
                    await catalog.clearTableDropPending(schemaName, ast.tableName);
                } else if (!ifExists) {
                    throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                }
                return `{"status":"ok"}\0`;
            });
        });
    } else if (ast.type === 'INSERT_INTO_EXPRESSION' || (boundNode && boundNode.type === 'BoundInsert')) {
        const initialLockRequests = (boundNode && boundNode.type === 'BoundInsert')
            ? collectBoundTableLocks(boundNode, [{ schemaName: boundNode.schema, tableName: boundNode.table, mode: 'ROW EXCLUSIVE' }])
            : (() => {
                const tableName = ast.table || ast.tableName;
                const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, tableName, searchPath);
                return [{ schemaName: resolved ? resolved.schema : (ast.schemaName ?? 'public'), tableName, mode: 'ROW EXCLUSIVE' }];
            })();

        return await withTableLocks({ lockManager, txManager, gucs, session }, initialLockRequests, async (waited) => {
            const curBound = (waited && boundNode && boundNode.type === 'BoundInsert') ? rebindAst() : boundNode;
            const target = (curBound && curBound.type === 'BoundInsert') ? curBound : ast;
            const tableName = target.table || target.tableName;
            let schemaName;
            if (curBound && curBound.type === 'BoundInsert') {
                schemaName = curBound.schema;
            } else {
                const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, tableName, searchPath);
                schemaName = resolved ? resolved.schema : (ast.schemaName ?? 'public');
            }
            assertWritableSchema(schemaName);
            const table = effectiveCatalog.resolveTable(schemaName, tableName);

            if (!table) {
                throw new ValidationError(`Table ${tableName} doesn't exist`, '42P01');
            }

            let rows;
            if (curBound && curBound.type === 'BoundInsert' && curBound.query) {
                // Materialize the full SELECT under one MVCC snapshot before inserting so
                // self-referential INSERT ... SELECT statements never suffer from the Halloween problem.
                const sourceRows = await withStatementSnapshot(txManager, session, (readTs) =>
                    planExecutor.collectQueryRows(curBound.query, session, readTs, params)
                );
                const targetIndexToSrcPos = new Map();
                (curBound.targetColumnIndices || []).forEach((colIdx, srcPos) => {
                    targetIndexToSrcPos.set(colIdx, srcPos);
                });

                rows = [];
                let insertSelectIter = 0;
                for (const srcRow of sourceRows) {
                    if ((++insertSelectIter & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(session, insertSelectIter);
                    }
                    const evaluatedRow = [];
                    for (let colIdx = 0; colIdx < table.columns.length; colIdx++) {
                        if (targetIndexToSrcPos.has(colIdx)) {
                            evaluatedRow.push(srcRow[targetIndexToSrcPos.get(colIdx)]);
                        } else {
                            // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves deterministic serial/default ordering
                            evaluatedRow.push(await evaluateInsertDefault(table, table.columns[colIdx], schemaName, effectiveCatalog, effectiveTables, searchPath, session));
                        }
                    }
                    rows.push(evaluatedRow);
                }
            } else if (curBound && curBound.type === 'BoundInsert') {
                rows = await withStatementSnapshot(txManager, session, async (readTs) => {
                    const subqueryCache = { full: new Map(), exists: new Map(), cte: new Map() };
                    const subqueryExecutor = (innerBoundSelect, outerRow, outerColumns, opt) =>
                        planExecutor.executeSubquery(innerBoundSelect, outerRow, outerColumns, session, readTs, params, opt, subqueryCache);
                    const evaluatedRows = [];
                    let boundInsertIter = 0;
                    for (const rowExprs of curBound.values) {
                        if ((++boundInsertIter & 0xff) === 0) {
                            // eslint-disable-next-line no-await-in-loop
                            await checkCancellationAndYield(session, boundInsertIter);
                        }
                        const evaluatedRow = [];
                        for (let colIdx = 0; colIdx < rowExprs.length; colIdx++) {
                            const expr = rowExprs[colIdx];
                            if (expr.type === 'BoundDefault' || expr.type === 'DEFAULT') {
                                // eslint-disable-next-line no-await-in-loop -- sequential allocation preserves deterministic serial order
                                evaluatedRow.push(await evaluateInsertDefault(table, table.columns[colIdx], schemaName, effectiveCatalog, effectiveTables, searchPath, session));
                            } else {
                                // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves side-effect order (e.g. nextval)
                                evaluatedRow.push(await evaluateExpressionAsync(effectiveTables, expr, [], [], [], null, subqueryExecutor, false, session, params));
                            }
                        }
                        evaluatedRows.push(evaluatedRow);
                    }
                    return evaluatedRows;
                });
            } else {
                rows = [];
                const rowDefs = ast.expressions.filter(exp => exp.type === 'ROW_DEFINITION');
                let astInsertIter = 0;
                for (const exp of rowDefs) {
                    if ((++astInsertIter & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(session, astInsertIter);
                    }
                    const evaluatedRow = [];
                    for (let colIdx = 0; colIdx < exp.expressions.length; colIdx++) {
                        const columnExpression = exp.expressions[colIdx];
                        if (columnExpression.type === 'DEFAULT') {
                            // eslint-disable-next-line no-await-in-loop
                            evaluatedRow.push(await evaluateInsertDefault(table, table.columns[colIdx], schemaName, effectiveCatalog, effectiveTables, searchPath, session));
                        } else {
                            // eslint-disable-next-line no-await-in-loop
                            evaluatedRow.push(await evaluateExpressionAsync(effectiveTables, columnExpression, [], [], [], null, null, false, session, params));
                        }
                    }
                    rows.push(evaluatedRow);
                }
            }

            for (let rowIdx = 0; rowIdx < rows.length; rowIdx++) {
                if (((rowIdx + 1) & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(session, rowIdx + 1);
                }
                const row = rows[rowIdx];
                if (row.length > table.columns.length) {
                    throw new ValidationError(`Number of values is bigger than the number of columns in the table ${ast.tableName}`, '42601');
                }

                for (let i = 0; i < row.length; i++) {
                    const colDef = table.columns[i];

                    try {
                        row[i] = validateAndCastValue(row[i], colDef, session, { schemaName, tableName });
                    } catch (err) {
                        throw new ValidationError(err.message, err.sqlState, err);
                    }
                }

                // Validate that all NOT NULL / PRIMARY KEY columns have values (PostgreSQL behavior)
                for (let i = row.length; i < table.columns.length; i++) {
                    const colDef = table.columns[i];
                    if (colDef.notNull || colDef.primaryKey) {
                        throw new ValidationError(
                            `Missing value for NOT NULL column ${colDef.name}`,
                            '23502',
                            { schemaName, tableName, columnName: colDef.name }
                        );
                    }
                }

                enforceCheckConstraints(table, row, effectiveTables, session, effectiveCatalog);
            }

            let affectedRows = rows;
            if (rows.length > 0) {
                if (curBound && curBound.type === 'BoundInsert' && curBound.onConflict) {
                    const upsertResult = await upsertValidatedRows({
                        rows,
                        table,
                        schemaName,
                        tableName,
                        targetAlias: curBound.alias || tableName,
                        onConflict: curBound.onConflict,
                        catalog: effectiveCatalog,
                        tables: effectiveTables,
                        searchPath,
                        lsm: effectiveLsm,
                        indexManager,
                        unifiedWal,
                        commitMutex,
                        txManager,
                        lockManager,
                        ssiManager,
                        gucs,
                        session,
                        params,
                        planExecutor
                    });
                    affectedRows = upsertResult.affectedRows;
                } else {
                    await insertValidatedRows({
                        rows,
                        table,
                        schemaName,
                        tableName,
                        catalog: effectiveCatalog,
                        lsm: effectiveLsm,
                        indexManager,
                        unifiedWal,
                        commitMutex,
                        txManager,
                        lockManager,
                        ssiManager,
                        gucs,
                        session
                    });
                }
            }
            const rowCount = affectedRows.length;
            if (curBound && curBound.type === 'BoundInsert' && curBound.returning) {
                const retAlias = curBound.alias || tableName;
                const retCols = table.columns.map(c => ({
                    ...c, schemaName, tableName, tableAlias: retAlias
                }));
                const fromClause = { type: 'BoundTable', schema: schemaName, table: tableName, alias: retAlias };
                const projectedRows = [];
                let returningIter = 0;
                for (const row of affectedRows) {
                    if ((++returningIter & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(session, returningIter);
                    }
                    const projected = [];
                    for (const se of curBound.returning) {
                        // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves side-effect order
                        const val = await evaluateExpressionAsync(
                            effectiveTables, se.boundExpression || se.expression, row, retCols, curBound.returning, fromClause, null, false, session, params
                        );
                        projected.push(val);
                    }
                    projectedRows.push({ _projected: projected, _sourceRow: row });
                }
                return planExecutor.formatResult(
                    projectedRows, curBound.returning, retCols, fromClause, session,
                    `INSERT 0 ${rowCount}`, rowCount, params, Boolean(execOptions?.returnObject)
                );
            }
            return `{"status":"ok","command":"INSERT 0 ${rowCount}","rowCount":${rowCount}}\0`;
        });
    } else if (ast.type === 'UPDATE_STATEMENT' || (boundNode && boundNode.type === 'BoundUpdate')) {
        const isBoundUpdate = boundNode && boundNode.type === 'BoundUpdate';
        if (isBoundUpdate) {
            assertWritableSchema(boundNode.schema);
            const lockRequests = collectBoundTableLocks(boundNode);
            return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async (waited) => {
                const curBound = waited ? rebindAst() : boundNode;
                assertWritableSchema(curBound.schema);
                return await withStatementSnapshot(txManager, session, (readTs) =>
                    planExecutor.executeUpdate(curBound, session, readTs, params, execOptions)
                );
            });
        }
        throw new ValidationError('UPDATE statement was not bound');
    } else if (ast.type === 'DELETE_STATEMENT' || (boundNode && boundNode.type === 'BoundDelete')) {
        const isBoundDelete = boundNode && boundNode.type === 'BoundDelete';
        if (isBoundDelete) {
            assertWritableSchema(boundNode.schema);
            const lockRequests = collectBoundTableLocks(boundNode);
            return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async (waited) => {
                const curBound = waited ? rebindAst() : boundNode;
                assertWritableSchema(curBound.schema);
                return await withStatementSnapshot(txManager, session, (readTs) =>
                    planExecutor.executeDelete(curBound, session, readTs, params, execOptions)
                );
            });
        }
        throw new ValidationError('DELETE statement was not bound');
    } else if (ast.type === 'CREATE_INDEX_STATEMENT') {
        if (ast.accessMethod && ast.accessMethod.toLowerCase() !== 'btree') {
            throw new ValidationError(`access method "${ast.accessMethod}" is not supported`, '0A000');
        }
        const buildIndexDef = (targetCatalog, schemaName, table) => {
            const hasExprs = Array.isArray(ast.expressions) && ast.expressions.some(Boolean);
            let expressions = null;
            let whereClause = null;
            if (hasExprs || ast.whereClause) {
                const idxBinder = new Binder(targetCatalog, [schemaName, ...searchPath]);
                const bindCtx = new BindingContext(targetCatalog);
                bindCtx.registerTable(table.name, table, schemaName);

                const assertIndexExprSafe = (boundNode, label) => {
                    if (idxBinder.expressionBinder.hasAggregates(boundNode)) {
                        throw new ValidationError(`aggregate functions are not allowed in ${label}`, '42803');
                    }
                    if (containsVolatileFunction(boundNode)) {
                        throw new ValidationError(`functions in ${label} must be marked IMMUTABLE`, '42P17');
                    }
                    const jsonStr = JSON.stringify(boundNode);
                    if (jsonStr.includes('"BoundSubquery"') || jsonStr.includes('"BoundSubqueryIn"') || jsonStr.includes('"BoundSubqueryExists"')) {
                        throw new ValidationError(`cannot use subquery in ${label}`, '0A000');
                    }
                };

                if (hasExprs) {
                    expressions = ast.expressions.map(slot => {
                        if (!slot || !slot.ast) return null;
                        const boundExpr = idxBinder.expressionBinder.bindExpression(slot.ast, bindCtx, null);
                        assertIndexExprSafe(boundExpr, 'index expression');
                        const enumRec = !TypeSystem.isBuiltinType(boundExpr.dataType)
                            ? targetCatalog.resolveEnumType?.(boundExpr.dataType, searchPath)
                            : null;
                        return {
                            ast: slot.ast,
                            bound: boundExpr,
                            dataType: boundExpr.dataType || 'TEXT',
                            sql: formatDefaultExpr(slot.ast),
                            ...(enumRec ? { enumLabels: [...enumRec.labels], enumOid: enumRec.oid ?? null } : {})
                        };
                    });
                }

                if (ast.whereClause) {
                    const boundWhere = idxBinder.expressionBinder.bindExpression(ast.whereClause, bindCtx, null, 'BOOLEAN');
                    if (boundWhere.dataType && boundWhere.dataType !== 'NULL' && boundWhere.dataType !== 'UNKNOWN' && !TypeSystem.isBoolean(boundWhere.dataType)) {
                        throw new ValidationError(`argument of WHERE must be type boolean, not type ${boundWhere.dataType}`, '42804');
                    }
                    assertIndexExprSafe(boundWhere, 'index predicate');
                    whereClause = {
                        ast: ast.whereClause,
                        bound: boundWhere,
                        sql: formatDefaultExpr(ast.whereClause)
                    };
                }
            }

            const columnOptions = Array.isArray(ast.columnSpecs)
                ? ast.columnSpecs.map(c => ({ direction: c.direction, nullsOrder: c.nullsOrder }))
                : ast.columns.map(() => ({ direction: 'ASC', nullsOrder: 'LAST' }));

            return {
                name: ast.indexName,
                tableName: table.name,
                schema: schemaName,
                columns: ast.columns,
                columnOptions,
                encodingVersion: 2,
                includeColumns: ast.includeColumns || [],
                unique: Boolean(ast.unique),
                ...(expressions && { expressions }),
                ...(whereClause && { whereClause })
            };
        };

        if (session && session.transaction) {
            const tx = session.transaction;
            const initialResolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
            if (!initialResolved) {
                throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
            }
            const lockRequests = [{ schemaName: initialResolved.schema, tableName: initialResolved.table.name, mode: 'SHARE' }];
            return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async () => {
                const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                if (!resolved) {
                    throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                }
                const { schema: schemaName, table } = resolved;
                assertWritableSchema(schemaName);
                assertObjectOwner(databaseManager, currentUser, table.owner, 'table', table.name);

                if (effectiveCatalog.hasIndex(ast.indexName, schemaName)) {
                    if (ast.ifNotExists) {
                        return `{"status":"ok"}\0`;
                    }
                    throw new ValidationError(`Index ${ast.indexName} already exists in schema ${schemaName}`, '42P07');
                }

                const indexDef = buildIndexDef(effectiveCatalog, schemaName, table);

                const visibleRows = await withStatementSnapshot(txManager, session, (readTs) =>
                    collectVisibleTableRows({
                        lsm: effectiveLsm,
                        schemaName,
                        tableName: table.name,
                        readTs,
                        overlay: tx.writeOverlay,
                        session
                    })
                );
                validateUniqueIndexColumnsAndRows({ indexDef, table, rows: visibleRows });

                const ov = ensureCatalogOverlay(tx);
                const idxDesc = new IndexDescriptor({ ...indexDef, isUncommitted: true });
                ov.indexes.set(`${schemaName}.${ast.indexName}`, {
                    op: 'create',
                    schemaName,
                    indexName: ast.indexName,
                    descriptor: idxDesc
                });
                ov.ops.push({
                    type: 'CREATE_INDEX',
                    schemaName,
                    tableName: table.name,
                    indexName: ast.indexName,
                    indexDef
                });
                bumpCatalogOverlayVersion(ov);
                return `{"status":"ok"}\0`;
            });
        }
        const preResolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath, currentUser);
        if (!preResolved) {
            throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        }
        const lockRequests = [{ schemaName: preResolved.schema, tableName: preResolved.table.name, mode: 'SHARE' }];
        return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async () => {
            return await commitMutex.runExclusive(async () => {
                const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                if (!resolved) {
                    throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                }
                const { schema: schemaName, table } = resolved;
                assertWritableSchema(schemaName);
                assertObjectOwner(databaseManager, currentUser, table.owner, 'table', table.name);

                if (catalog.hasIndex(ast.indexName, schemaName)) {
                    if (ast.ifNotExists) {
                        return `{"status":"ok"}\0`;
                    }
                    throw new ValidationError(`Index ${ast.indexName} already exists in schema ${schemaName}`, '42P07');
                }

                // Build index definition from AST
                const indexDef = buildIndexDef(catalog, schemaName, table);

                // Mark pending FIRST for crash recovery
                await catalog.markIndexPending(indexDef.name, 'CREATE', indexDef, schemaName);

                // Checkpoint before opening/registering the new index so unified.log contains no stale entries from an earlier dropped index of the same name.
                await unifiedWal.checkpointAll();

                try {
                    // Backfill live rows at current committed timestamp and write index entries at a new commitTs
                    const readTs = txManager.lastCommittedTs;
                    const commitTs = await txManager.allocateCommitTs();
                    const index = await indexManager.createIndex(indexDef, table, lsm, { readTs, commitTs, session });

                    // Register with UnifiedWal for atomic writes
                    unifiedWal.register(`idx:${schemaName}.${indexDef.name}`, index.lsm);

                    // Persist to catalog (clears pending) and publish the new commitTs
                    await catalog.createIndex(indexDef, { commitTs });
                    const replRec = databaseManager.replicationManager?.recordCommitTs(currentDbName, commitTs);
                    if (replRec?.flushPromise) {
                        await replRec.flushPromise;
                        await databaseManager.replicationManager.waitForSyncReplication(replRec.lsn, gucs.getOrNull('synchronous_commit'));
                    }
                    txManager.publishCommitTs(commitTs);
                } catch (err) {
                    // Cleanup orphaned index files, WAL registration, and catalog pending marker
                    unifiedWal.unregister(`idx:${schemaName}.${indexDef.name}`);
                    await indexManager.cleanupOrphanedIndex(indexDef.name, schemaName);
                    await catalog.dropIndex(indexDef.name, true, schemaName);
                    if (!err.sqlState && err.message) {
                        if (/duplicate values/i.test(err.message)) {
                            err.sqlState = '23505';
                        } else if (/Column .+ does not exist/i.test(err.message)) {
                            err.sqlState = '42703';
                        }
                    }
                    throw err;
                }

                return `{"status":"ok"}\0`;
            });
        });
    } else if (ast.type === 'DROP_INDEX_STATEMENT') {
        const ifExists = ast.ifExists || false;
        const indexName = ast.indexName;
        const explicitSchema = ast.schemaName || null;

        const resolveIndexTarget = (targetCatalog) => {
            if (explicitSchema) {
                const idx = targetCatalog.resolveIndex(explicitSchema, indexName);
                return idx ? { schemaName: explicitSchema, existingIndex: idx } : null;
            }
            const resolved = targetCatalog.resolveIndexBySearchPath(indexName, searchPath);
            return resolved ? { schemaName: resolved.schema, existingIndex: resolved.index } : null;
        };

        if (session && session.transaction) {
            const tx = session.transaction;
            if (explicitSchema) {
                assertWritableSchema(explicitSchema);
            }
            const preResolved = resolveIndexTarget(effectiveCatalog);
            const lockRequests = preResolved
                ? [{ schemaName: preResolved.schemaName, tableName: preResolved.existingIndex.tableName, mode: 'ACCESS EXCLUSIVE' }]
                : [];
            return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, () => {
                const resolved = resolveIndexTarget(effectiveCatalog);
                if (!resolved) {
                    if (!ifExists) {
                        const displayName = explicitSchema ? `${explicitSchema}.${indexName}` : indexName;
                        throw new ValidationError(`Index ${displayName} doesn't exist`, '42704');
                    }
                    return `{"status":"ok"}\0`;
                }
                const { schemaName, existingIndex } = resolved;
                assertWritableSchema(schemaName);
                const owningTable = effectiveCatalog.resolveTable(schemaName, existingIndex.tableName);
                const ownerName = owningTable?.owner || effectiveCatalog.getSchema(schemaName)?.owner || 'postgres';
                assertObjectOwner(databaseManager, currentUser, ownerName, 'index', indexName);

                const ov = ensureCatalogOverlay(tx);
                const idxKey = `${schemaName}.${indexName}`;
                const prev = ov.indexes.get(idxKey);
                if (prev?.op === 'create' && !catalog.resolveIndex(schemaName, indexName)) {
                    ov.indexes.delete(idxKey);
                } else {
                    ov.indexes.set(idxKey, { op: 'drop', schemaName, indexName, descriptor: null });
                }
                ov.ops.push({ type: 'DROP_INDEX', schemaName, indexName, ifExists });
                bumpCatalogOverlayVersion(ov);
                return `{"status":"ok"}\0`;
            });
        }

        if (explicitSchema) {
            assertWritableSchema(explicitSchema);
        }
        const preResolved = resolveIndexTarget(catalog);
        const lockRequests = preResolved
            ? [{ schemaName: preResolved.schemaName, tableName: preResolved.existingIndex.tableName, mode: 'ACCESS EXCLUSIVE' }]
            : [];
        return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async () => {
            return await commitMutex.runExclusive(async () => {
                const resolved = resolveIndexTarget(catalog);
                if (!resolved) {
                    if (!ifExists) {
                        const displayName = explicitSchema ? `${explicitSchema}.${indexName}` : indexName;
                        throw new ValidationError(`Index ${displayName} doesn't exist`, '42704');
                    }
                    return `{"status":"ok"}\0`;
                }
                const { schemaName, existingIndex } = resolved;

                assertWritableSchema(schemaName);
                const owningTable = catalog.resolveTable(schemaName, existingIndex.tableName);
                const ownerName = owningTable?.owner || catalog.getSchema(schemaName)?.owner || 'postgres';
                assertObjectOwner(databaseManager, currentUser, ownerName, 'index', indexName);

                // Mark pending for crash recovery - ensures drop completes on restart
                await catalog.markIndexPending(indexName, 'DROP', null, schemaName);

                // Unregister from UnifiedWal first (prevent new writes)
                unifiedWal.unregister(`idx:${schemaName}.${indexName}`);

                // Drop from IndexManager (closes LSM, cleans up files)
                await indexManager.dropIndex(indexName, ifExists, schemaName);

                // Drop from catalog (clears pending)
                await catalog.dropIndex(indexName, ifExists, schemaName);

                // Truncate unified.log so pre-drop index WAL records cannot replay if an index with the same name is created later.
                await unifiedWal.checkpointAll();

                return `{"status":"ok"}\0`;
            });
        });
    } else if (ast.type === 'SET_CONSTRAINTS_STATEMENT') {
        const tx = session?.transaction || null;
        if (!tx) {
            return `{"status":"ok","command":"SET CONSTRAINTS","notice":{"severity":"WARNING","code":"25P01","message":"SET CONSTRAINTS can only be used in transaction blocks"}}\0`;
        }

        if (ast.all) {
            if (ast.mode === 'IMMEDIATE' && tx.writeOverlay && tx.writeOverlay.size > 0) {
                await withStatementSnapshot(txManager, session, (readTs) =>
                    ForeignKeyManager.validateCommitOverlay({
                        overlay: tx.writeOverlay,
                        catalog: effectiveCatalog,
                        lsm: effectiveLsm,
                        indexManager,
                        validateAll: true,
                        readTs
                    })
                );
            }
            tx.deferredAll = ast.mode === 'DEFERRED';
            tx.deferredConstraints.clear();
            return `{"status":"ok","command":"SET CONSTRAINTS"}\0`;
        }

        const findConstraintMatches = (constraintName) => {
            const target = constraintName.toLowerCase();
            const fks = [];
            let foundNonDeferrableOther = false;
            const visitedSchemas = new Set();
            const inspectSchema = (schema) => {
                if (!schema || schema.isVirtual || visitedSchemas.has(schema.name)) return;
                visitedSchemas.add(schema.name);
                for (const table of schema.tables.values()) {
                    if (table.isVirtual) continue;
                    for (const fk of table.foreignKeys || []) {
                        if (String(fk.name || '').toLowerCase() === target) {
                            fks.push(fk);
                        }
                    }
                    const pkName = (table.primaryKeyConstraintName || `${table.name}_pkey`).toLowerCase();
                    if (table.getPrimaryKeyColumns().length > 0 && pkName === target) {
                        foundNonDeferrableOther = true;
                    }
                    for (const cc of table.checkConstraints || []) {
                        if (String(cc.name || '').toLowerCase() === target) {
                            foundNonDeferrableOther = true;
                        }
                    }
                    for (const idx of table.indexes.values()) {
                        if (idx.unique && String(idx.name || '').toLowerCase() === target) {
                            foundNonDeferrableOther = true;
                        }
                    }
                }
            };

            for (const schemaName of searchPath) {
                inspectSchema(effectiveCatalog.getSchema(schemaName));
            }
            if (fks.length === 0 && !foundNonDeferrableOther) {
                for (const schema of effectiveCatalog.schemas.values()) {
                    inspectSchema(schema);
                }
            }
            return { fks, foundNonDeferrableOther };
        };

        const targetFilterSet = new Set();
        for (const cName of ast.names) {
            const { fks, foundNonDeferrableOther } = findConstraintMatches(cName);
            if (fks.length === 0 && !foundNonDeferrableOther) {
                throw new ValidationError(`constraint "${cName}" does not exist`, '42704');
            }
            const hasDeferrable = fks.some(fk => Boolean(fk.deferrable));
            if (ast.mode === 'DEFERRED' && !hasDeferrable) {
                throw new ValidationError(`constraint "${cName}" is not deferrable`, '55000');
            }
            targetFilterSet.add(cName.toLowerCase());
        }

        if (ast.mode === 'IMMEDIATE' && tx.writeOverlay && tx.writeOverlay.size > 0) {
            await withStatementSnapshot(txManager, session, (readTs) =>
                ForeignKeyManager.validateCommitOverlay({
                    overlay: tx.writeOverlay,
                    catalog: effectiveCatalog,
                    lsm: effectiveLsm,
                    indexManager,
                    tx,
                    constraintFilter: targetFilterSet,
                    validateAll: false,
                    readTs
                })
            );
        }

        const isDeferred = ast.mode === 'DEFERRED';
        for (const cName of targetFilterSet) {
            tx.deferredConstraints.set(cName, isDeferred);
        }
        return `{"status":"ok","command":"SET CONSTRAINTS"}\0`;
    } else if (ast.type === 'GRANT_PRIVILEGES_STATEMENT' || ast.type === 'REVOKE_PRIVILEGES_STATEMENT') {
        const action = ast.type === 'GRANT_PRIVILEGES_STATEMENT' ? 'GRANT' : 'REVOKE';
        for (const grantee of ast.grantees) {
            if (grantee !== PUBLIC_GRANTEE && !databaseManager.getRole(grantee)) {
                throw new ValidationError(`Role "${grantee}" does not exist`, '42704');
            }
        }
        if (ast.withGrantOption && ast.grantees.includes(PUBLIC_GRANTEE)) {
            throw new ValidationError('grant options can only be granted to roles', '0LP01');
        }

        const effectiveObjectType = ast.objectType === 'ALL_TABLES_IN_SCHEMA' ? 'TABLE' : ast.objectType;
        const privileges = normalizePrivileges(effectiveObjectType, ast.privileges);

        if (ast.objectType === 'DATABASE') {
            for (const dbName of ast.targets) {
                if (!databaseManager.hasDatabase(dbName)) {
                    throw new ValidationError(`Database ${dbName} doesn't exist`, '3D000');
                }
                const dbMeta = databaseManager.getDatabaseMeta(dbName);
                assertCanGrantOrRevokeOnObject(
                    databaseManager, currentUser, dbMeta.owner, dbMeta.grantOptions, privileges, 'database', dbName
                );
            }
            for (const dbName of ast.targets) {
                const dbMeta = databaseManager.getDatabaseMeta(dbName);
                const { nextAcl, nextGrantOpt } = computeUpdatedAclMaps({
                    action,
                    privileges,
                    grantees: ast.grantees,
                    withGrantOption: Boolean(ast.withGrantOption),
                    grantOptionFor: Boolean(ast.grantOptionFor),
                    currentAcl: dbMeta.acl,
                    currentGrantOpt: dbMeta.grantOptions
                });
                // eslint-disable-next-line no-await-in-loop
                await databaseManager.updateDatabaseAcl(dbName, nextAcl, nextGrantOpt);
            }
            return `{"status":"ok"}\0`;
        }

        return await commitMutex.runExclusive(async () => {
            const ops = [];
            if (ast.objectType === 'SCHEMA') {
                for (const schemaName of ast.targets) {
                    assertWritableSchema(schemaName);
                    const schema = catalog.getSchema(schemaName);
                    if (!schema) {
                        throw new ValidationError(`Schema ${schemaName} doesn't exist`, '3F000');
                    }
                    assertCanGrantOrRevokeOnObject(
                        databaseManager, currentUser, schema.owner, schema.grantOptions, privileges, 'schema', schemaName
                    );
                    ops.push({ objectType: 'SCHEMA', schemaName, name: schemaName, descriptor: schema });
                }
            } else if (ast.objectType === 'TABLE') {
                for (const target of ast.targets) {
                    const resolved = resolveRelationWithSchema(
                        catalog, target.schemaName, target.tableName, searchPath, currentUser
                    );
                    if (!resolved) {
                        const displayName = target.schemaName
                            ? `${target.schemaName}.${target.tableName}`
                            : target.tableName;
                        throw new ValidationError(`Table ${displayName} doesn't exist`, '42P01');
                    }
                    assertWritableSchema(resolved.schema);
                    assertCanGrantOrRevokeOnObject(
                        databaseManager,
                        currentUser,
                        resolved.descriptor.owner,
                        resolved.descriptor.grantOptions,
                        privileges,
                        resolved.kind === 'VIEW' ? 'view' : 'table',
                        resolved.descriptor.name
                    );
                    ops.push({
                        objectType: resolved.kind,
                        schemaName: resolved.schema,
                        name: resolved.descriptor.name,
                        descriptor: resolved.descriptor
                    });
                }
            } else if (ast.objectType === 'ALL_TABLES_IN_SCHEMA') {
                for (const schemaName of ast.schemas) {
                    assertWritableSchema(schemaName);
                    const schema = catalog.getSchema(schemaName);
                    if (!schema) {
                        throw new ValidationError(`Schema ${schemaName} doesn't exist`, '3F000');
                    }
                    for (const table of schema.tables.values()) {
                        assertCanGrantOrRevokeOnObject(
                            databaseManager, currentUser, table.owner, table.grantOptions, privileges, 'table', table.name
                        );
                        ops.push({ objectType: 'TABLE', schemaName, name: table.name, descriptor: table });
                    }
                    for (const view of schema.views.values()) {
                        assertCanGrantOrRevokeOnObject(
                            databaseManager, currentUser, view.owner, view.grantOptions, privileges, 'view', view.name
                        );
                        ops.push({ objectType: 'VIEW', schemaName, name: view.name, descriptor: view });
                    }
                }
            }

            for (const op of ops) {
                const { nextAcl, nextGrantOpt } = computeUpdatedAclMaps({
                    action,
                    privileges,
                    grantees: ast.grantees,
                    withGrantOption: Boolean(ast.withGrantOption),
                    grantOptionFor: Boolean(ast.grantOptionFor),
                    currentAcl: op.descriptor.acl,
                    currentGrantOpt: op.descriptor.grantOptions
                });
                // eslint-disable-next-line no-await-in-loop
                await catalog.updateObjectAcl(op.objectType, op.schemaName, op.name, nextAcl, nextGrantOpt);
            }

            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'SET_ROLE_STATEMENT' || ast.type === 'RESET_ROLE_STATEMENT') {
        const tx = session?.transaction;
        const isReset = ast.type === 'RESET_ROLE_STATEMENT' || ast.isReset;
        if (!isReset) {
            const targetRole = databaseManager.getRole(ast.roleName);
            if (!targetRole) {
                throw new ValidationError(`role "${ast.roleName}" does not exist`, '22023');
            }
            const sessionUser = getSessionUser(session);
            if (!isSuperuser(databaseManager, sessionUser) && !isMemberOf(databaseManager, sessionUser, ast.roleName)) {
                throw new ValidationError(`permission denied to set role "${ast.roleName}"`, '42501');
            }
        }
        const prevVal = tx ? gucs.get('role') : undefined;
        if (isReset) {
            gucs.reset('role');
        } else {
            gucs.set('role', ast.roleName);
        }
        if (tx && prevVal !== undefined) {
            if (ast.scope === 'LOCAL') {
                if (!tx.localGucs.has('role')) {
                    tx.localGucs.set('role', prevVal);
                }
            } else {
                tx.localGucs.delete('role');
            }
        }
        syncSessionRoleState(session, gucs, databaseManager);
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'SET_SESSION_AUTHORIZATION_STATEMENT' || ast.type === 'RESET_SESSION_AUTHORIZATION_STATEMENT') {
        const authUser = getAuthenticatedUser(session);
        const isReset = ast.type === 'RESET_SESSION_AUTHORIZATION_STATEMENT' || ast.isDefault;
        const targetRole = isReset ? authUser : ast.roleName;
        if (!isSuperuser(databaseManager, authUser) && targetRole !== authUser) {
            throw new ValidationError('permission denied to set session authorization', '42501');
        }
        if (!databaseManager.getRole(targetRole)) {
            throw new ValidationError(`role "${targetRole}" does not exist`, '22023');
        }
        const tx = session?.transaction;
        const prevSessionUser = getSessionUser(session);
        const prevRoleVal = tx ? gucs.get('role') : undefined;
        if (session) {
            session.user = targetRole;
        }
        gucs.reset('role');
        if (tx) {
            if (ast.scope === 'LOCAL') {
                if (tx.localSessionUser === undefined) {
                    tx.localSessionUser = prevSessionUser;
                }
                if (prevRoleVal !== undefined && !tx.localGucs.has('role')) {
                    tx.localGucs.set('role', prevRoleVal);
                }
            } else {
                tx.localSessionUser = undefined;
                tx.localGucs.delete('role');
            }
        }
        syncSessionRoleState(session, gucs, databaseManager);
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'RESET_STATEMENT' || ast.type === 'DISCARD_STATEMENT') {
        const resetAllSessionSettings = () => {
            for (const item of gucs.getAll()) {
                const def = gucs.getDefinition(item.name);
                if (!def.readOnly) {
                    if (
                        (def.name === 'synchronous_standby_names' || def.name === 'log_min_duration_statement') &&
                        !isSuperuser(databaseManager, currentUser)
                    ) {
                        continue;
                    }
                    gucs.reset(def.name);
                }
            }
            if (session) {
                session.searchPath = gucs.getSearchPathArray();
            }
            if (!session?.transaction && isSuperuser(databaseManager, currentUser)) {
                databaseManager.replicationManager?.setSynchronousStandbyNames(gucs.get('synchronous_standby_names'));
                databaseManager.replicationManager?.setSynchronousCommit(gucs.get('synchronous_commit'));
            }
            syncSessionRoleState(session, gucs, databaseManager);
        };

        if (ast.type === 'DISCARD_STATEMENT') {
            if (ast.target === 'ALL') {
                if (session?.transaction) {
                    throw new ValidationError('DISCARD ALL cannot run inside a transaction block', '25001');
                }
                planExecutor?.planCache?.clear();
                if (typeof session?.clearPreparedStatements === 'function') {
                    session.clearPreparedStatements();
                } else {
                    session?.closeNonHoldablePortals?.();
                    session?.preparedStatements?.clear();
                }
                if (session?._advisorySessionId && session._advisoryLockManagers instanceof Set) {
                    for (const lm of session._advisoryLockManagers) {
                        lm.releaseAllSessionAdvisoryLocks(session._advisorySessionId, true);
                    }
                    session._advisoryLockManagers.clear();
                }
                if (session?.authenticatedUser) {
                    session.user = session.authenticatedUser;
                }
                getSessionRegistry().unsubscribeAll(session);
                resetAllSessionSettings();
            } else if (ast.target === 'PLANS') {
                planExecutor?.planCache?.clear();
            }
            return `{"status":"ok","command":"DISCARD ${ast.target}"}\0`;
        }

        if (ast.all) {
            resetAllSessionSettings();
            return `{"status":"ok"}\0`;
        }
        const paramName = ast.variable.toLowerCase();
        if (paramName === 'synchronous_standby_names' || paramName === 'log_min_duration_statement') {
            assertSuperuser(databaseManager, currentUser, `permission denied to set parameter "${paramName}"`);
        }
        gucs.reset(paramName);
        if (paramName === 'synchronous_standby_names' && !session?.transaction) {
            databaseManager.replicationManager?.setSynchronousStandbyNames(gucs.get('synchronous_standby_names'));
        }
        if (paramName === 'synchronous_commit' && !session?.transaction && isSuperuser(databaseManager, currentUser)) {
            databaseManager.replicationManager?.setSynchronousCommit(gucs.get('synchronous_commit'));
        }
        if (paramName === 'search_path' && session) {
            session.searchPath = gucs.getSearchPathArray();
        }
        if (paramName === 'role') {
            syncSessionRoleState(session, gucs, databaseManager);
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'LISTEN_STATEMENT') {
        if (session?.transaction) {
            if (!Array.isArray(session.transaction.pendingListenOps)) {
                session.transaction.pendingListenOps = [];
            }
            session.transaction.pendingListenOps.push({ op: 'LISTEN', channel: ast.channel });
        } else {
            getSessionRegistry().subscribeChannel(session, ast.channel);
        }
        return `{"status":"ok","command":"LISTEN"}\0`;
    } else if (ast.type === 'UNLISTEN_STATEMENT') {
        if (session?.transaction) {
            if (!Array.isArray(session.transaction.pendingListenOps)) {
                session.transaction.pendingListenOps = [];
            }
            session.transaction.pendingListenOps.push({ op: 'UNLISTEN', all: Boolean(ast.all), channel: ast.channel });
        } else if (ast.all) {
            getSessionRegistry().unsubscribeAll(session);
        } else {
            getSessionRegistry().unsubscribeChannel(session, ast.channel);
        }
        return `{"status":"ok","command":"UNLISTEN"}\0`;
    } else if (ast.type === 'NOTIFY_STATEMENT') {
        getSessionRegistry().queueOrPublishNotification(session, ast.channel, ast.payload, currentDbName);
        return `{"status":"ok","command":"NOTIFY"}\0`;
    } else if (ast.type === 'SET_STATEMENT') {
        const paramName = ast.variable.toLowerCase();
        const tx = session?.transaction;
        if (tx && paramName === 'transaction_isolation' && tx.hasExecutedStatement) {
            throw new ValidationError('SET TRANSACTION ISOLATION LEVEL must be called before any query', '25001');
        }
        if (paramName === 'synchronous_standby_names' || paramName === 'log_min_duration_statement') {
            assertSuperuser(databaseManager, currentUser, `permission denied to set parameter "${paramName}"`);
        }
        const prevVal = tx ? (gucs.has(paramName) ? gucs.get(paramName) : undefined) : undefined;
        if (ast.isDefault) {
            gucs.reset(paramName);
        } else {
            const rawValue = paramName === 'search_path' ? ast.schemas : ast.value;
            gucs.set(paramName, rawValue, { catalog });
        }
        if (paramName === 'synchronous_standby_names' && !tx) {
            databaseManager.replicationManager?.setSynchronousStandbyNames(gucs.get('synchronous_standby_names'));
        }
        if (paramName === 'synchronous_commit' && !tx && isSuperuser(databaseManager, currentUser)) {
            databaseManager.replicationManager?.setSynchronousCommit(gucs.get('synchronous_commit'));
        }
        if (tx && paramName === 'transaction_isolation') {
            tx.isolationLevel = gucs.get('transaction_isolation');
        }
        if (tx && prevVal !== undefined) {
            if (ast.scope === 'LOCAL') {
                if (!tx.localGucs.has(paramName)) {
                    tx.localGucs.set(paramName, prevVal);
                }
            } else {
                tx.localGucs.delete(paramName);
            }
        }
        if (paramName === 'search_path' && session) {
            session.searchPath = gucs.getSearchPathArray();
        }
        // Outside a transaction block, PostgreSQL mirrors default_transaction_isolation
        // in transaction_isolation so SHOW TRANSACTION ISOLATION LEVEL stays in sync.
        if (paramName === 'default_transaction_isolation' && !tx) {
            gucs.set('transaction_isolation', gucs.get('default_transaction_isolation'));
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'SHOW_STATEMENT') {
        let result;
        switch (ast.target) {
            case 'SEARCH_PATH':
                result = {
                    rows: [[gucs.get('search_path')]],
                    columnNames: ['search_path'],
                    columnTypes: ['TEXT']
                };
                break;
            case 'SCHEMAS':
                result = SystemTables.getSchemasList(effectiveCatalog);
                break;
            case 'GUC': {
                syncSessionRoleState(session, gucs, databaseManager);
                const def = gucs.getDefinition(ast.variable);
                let value = gucs.get(ast.variable);
                if (def.name === 'default_transaction_read_only' && databaseManager.isStandby()) {
                    value = 'on';
                } else if (def.name === 'in_hot_standby') {
                    value = databaseManager.isStandby() ? 'on' : 'off';
                }
                result = {
                    rows: [[value]],
                    columnNames: [def.name],
                    columnTypes: ['TEXT']
                };
                break;
            }
            case 'ALL': {
                syncSessionRoleState(session, gucs, databaseManager);
                const all = gucs.getAll();
                const inRecovery = databaseManager.isStandby();
                result = {
                    rows: all.map(item => [
                        item.name,
                        (item.name === 'default_transaction_read_only' || item.name === 'in_hot_standby') && inRecovery
                            ? 'on'
                            : item.setting,
                        item.description
                    ]),
                    columnNames: ['name', 'setting', 'description'],
                    columnTypes: ['TEXT', 'TEXT', 'TEXT']
                };
                break;
            }
            case 'TABLES': {
                const isTableVisible = (schema, table) =>
                    hasSchemaPrivilege(databaseManager, schema, currentUser, 'USAGE') &&
                    hasAnyRelationPrivilege(databaseManager, table, currentUser);
                result = SystemTables.getTablesList(effectiveCatalog, isTableVisible);
                break;
            }
            case 'COLUMNS': {
                const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                assertAnyRelationPrivilege(databaseManager, resolved.table, currentUser);
                result = SystemTables.getColumnsList(effectiveCatalog, ast.tableName, resolved.schema);
                break;
            }
            case 'INDEXES': {
                if (ast.tableName) {
                    const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                    if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                    assertAnyRelationPrivilege(databaseManager, resolved.table, currentUser);
                    result = SystemTables.getIndexesList(effectiveCatalog, ast.tableName, resolved.schema);
                } else {
                    const isTableVisible = (schema, table) =>
                        hasSchemaPrivilege(databaseManager, schema, currentUser, 'USAGE') &&
                        hasAnyRelationPrivilege(databaseManager, table, currentUser);
                    result = SystemTables.getIndexesList(effectiveCatalog, null, 'public', isTableVisible);
                }
                break;
            }
            case 'CONSTRAINTS': {
                if (ast.tableName) {
                    const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
                    if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                    assertAnyRelationPrivilege(databaseManager, resolved.table, currentUser);
                    result = SystemTables.getConstraintsList(effectiveCatalog, ast.tableName, resolved.schema);
                } else {
                    const isTableVisible = (schema, table) =>
                        hasSchemaPrivilege(databaseManager, schema, currentUser, 'USAGE') &&
                        hasAnyRelationPrivilege(databaseManager, table, currentUser);
                    result = SystemTables.getConstraintsList(effectiveCatalog, null, 'public', isTableVisible);
                }
                break;
            }
            default:
                throw new ValidationError(`Unknown SHOW target: ${ast.target}`, '42601');
        }

        return formatShowResult(result);

    } else if (ast.type === 'SHOW_TABLE_STATS_STATEMENT') {
        const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
        if (!resolved) {
            throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        }
        assertAnyRelationPrivilege(databaseManager, resolved.table, currentUser);
        const rowCount = catalog.getRowCount(`${resolved.schema}.${ast.tableName}`);
        return `{"status":"ok","rows":[[${rowCount}]],"column_names":["row_count"],"column_types":["INTEGER"]}\0`;

    } else if (ast.type === 'ANALYZE_STATEMENT') {
        const analyzeTargetTable = async (targetSchemaName, targetTableName, requireOwnership = true) => {
            const preResolved = resolveTableWithSchema(effectiveCatalog, targetSchemaName, targetTableName, searchPath, currentUser);
            if (!preResolved) {
                if (requireOwnership) {
                    throw new ValidationError(`Table ${targetSchemaName ? `${targetSchemaName}.` : ''}${targetTableName} doesn't exist`, '42P01');
                }
                return;
            }
            if (preResolved.table.isVirtual) {
                if (requireOwnership) {
                    throw new ValidationError(`Cannot analyze virtual system table ${preResolved.schema}.${targetTableName}`, '42501');
                }
                return;
            }
            if (requireOwnership) {
                assertObjectOwner(databaseManager, currentUser, preResolved.table.owner, 'table', preResolved.table.name);
            } else if (!isObjectOwner(databaseManager, currentUser, preResolved.table.owner)) {
                // Match PostgreSQL: database-wide bare ANALYZE silently skips tables the caller does not own.
                return;
            }
            const lockRequests = [{ schemaName: preResolved.schema, tableName: preResolved.table.name, mode: 'SHARE UPDATE EXCLUSIVE' }];

            await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async (waited) => {
                const resolved = waited
                    ? resolveTableWithSchema(effectiveCatalog, targetSchemaName, targetTableName, searchPath, currentUser)
                    : preResolved;
                if (!resolved) {
                    if (requireOwnership) {
                        throw new ValidationError(`Table ${targetSchemaName ? `${targetSchemaName}.` : ''}${targetTableName} doesn't exist`, '42P01');
                    }
                    return;
                }
                const { schema: schemaName, table } = resolved;
                if (table.isVirtual) {
                    if (requireOwnership) {
                        throw new ValidationError(`Cannot analyze virtual system table ${schemaName}.${targetTableName}`, '42501');
                    }
                    return;
                }
                if (requireOwnership) {
                    assertObjectOwner(databaseManager, currentUser, table.owner, 'table', table.name);
                } else if (!isObjectOwner(databaseManager, currentUser, table.owner)) {
                    return;
                }
                const statsKey = `${schemaName}.${table.name}`;

                // Reservoir sampling over MVCC-visible live rows: collect at most MAX_SAMPLE_SIZE rows
                const { startKey, endKey } = buildRowScanRange(table.name, schemaName);
                const { sample, totalCount } = await withStatementSnapshot(txManager, session, async (readTs) => {
                    if (session && session.transaction) {
                        const visible = await collectVisibleTableRows({
                            lsm: effectiveLsm,
                            schemaName,
                            tableName: table.name,
                            readTs,
                            overlay: session.transaction.writeOverlay
                        });
                        const mapped = visible.map(item => ({ value: item.row }));
                        return await reservoirSample((async function* () { yield* mapped; })(), MAX_SAMPLE_SIZE);
                    }
                    const scanStream = effectiveLsm.scanVersioned(startKey, endKey, readTs);
                    return await reservoirSample(scanStream, MAX_SAMPLE_SIZE);
                });

                // Reset the in-memory row count to the true count without re-triggering auto-ANALYZE
                const currentCount = catalog.getRowCount(statsKey);
                catalog.updateStats(statsKey, totalCount - currentCount, { fromAnalyze: true });
                catalog.stats.resetMutationCount(statsKey, totalCount);

                // Wipe previous column stats so dropped columns don't linger
                catalog.stats.clearColumnStats(statsKey);

                // Collect statistics (nullFrac, nDistinct, histogram, MCVs) for ALL columns
                for (let colIndex = 0; colIndex < table.columns.length; colIndex++) {
                    const colName = table.columns[colIndex].name;
                    const colStats = computeColumnStats(sample, colIndex, totalCount, {
                        numBuckets: DEFAULT_NUM_BUCKETS
                    });
                    catalog.stats.setColumnStats(statsKey, colName, colStats);
                }

                planExecutor?.planCache?.invalidateTable(statsKey);
            });
        };

        if (!ast.tableName) {
            const targets = [];
            for (const [schemaName, schemaDesc] of effectiveCatalog.schemas.entries()) {
                if (schemaDesc.isVirtual) continue;
                for (const [tblName, tblDesc] of schemaDesc.tables.entries()) {
                    if (tblDesc.isVirtual) continue;
                    targets.push({ schemaName, tableName: tblName });
                }
            }
            targets.sort((a, b) =>
                a.schemaName.localeCompare(b.schemaName) || a.tableName.localeCompare(b.tableName)
            );
            for (const target of targets) {
                // eslint-disable-next-line no-await-in-loop
                await analyzeTargetTable(target.schemaName, target.tableName, false);
            }
            return `{"status":"ok"}\0`;
        }

        await analyzeTargetTable(ast.schemaName, ast.tableName, true);
        return `{"status":"ok"}\0`;

    } else if (ast.type === 'SHOW_COLUMN_STATS_STATEMENT') {
        const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
        if (!resolved) {
            throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        }
        assertAnyRelationPrivilege(databaseManager, resolved.table, currentUser);
        const colStats = effectiveCatalog.getColumnStats(`${resolved.schema}.${ast.tableName}`);
        const rows = [];
        for (const [colName, stats] of [...colStats].sort((a, b) => a[0].localeCompare(b[0]))) {
            const printableHistogram = (stats.histogram || []).map(v =>
                (v === null || v === undefined) ? null : toOutputValue(v, session)
            );
            rows.push([
                colName,
                stats.nullFrac,
                stats.nDistinct,
                JSON.stringify(printableHistogram)
            ]);
        }
        const rowsStr = rows.map(row =>
            '[' + row.map(v => v === null ? 'null' : JSON.stringify(v)).join(', ') + ']'
        ).join(', ');
        const colNames = ['column_name', 'null_frac', 'n_distinct', 'histogram_bounds'];
        const colTypes = ['VARCHAR', 'NUMERIC', 'INTEGER', 'VARCHAR'];
        const colNamesStr = colNames.map(n => `"${n}"`).join(', ');
        const colTypesStr = colTypes.map(t => `"${t}"`).join(', ');
        return `{"status":"ok","rows":[${rowsStr}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;

    } else if (ast.type === 'DESCRIBE_STATEMENT') {
        const resolved = resolveTableWithSchema(effectiveCatalog, ast.schemaName, ast.tableName, searchPath, currentUser);
        if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        assertAnyRelationPrivilege(databaseManager, resolved.table, currentUser);
        const result = SystemTables.describeTable(effectiveCatalog, ast.tableName, resolved.schema);
        if (!result) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');

        const rowsStr = result.rows.map(row =>
            '[' + row.map(v => v === null ? 'null' : JSON.stringify(v)).join(', ') + ']'
        ).join(', ');
        const colNamesStr = result.columnNames.map(n => `"${n}"`).join(', ');
        const colTypesStr = result.columnTypes.map(t => `"${t}"`).join(', ');
        return `{"status":"ok","rows":[${rowsStr}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;

    } else if (ast.type === 'EXPLAIN_STATEMENT' || (boundNode && boundNode.type === 'EXPLAIN_STATEMENT')) {
        const target = (boundNode && boundNode.type === 'EXPLAIN_STATEMENT') ? boundNode : ast;
        const innerBound = target.statement;

        if (!innerBound || !['BoundSelect', 'BoundSetOperation', 'BoundUpdate', 'BoundDelete'].includes(innerBound.type)) {
            throw new ValidationError('EXPLAIN currently only supports SELECT, UPDATE and DELETE statements', '0A000');
        }

        if (target.analyze) {
            const lockRequests = collectBoundTableLocks(innerBound);
            return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async (waited) => {
                const curTarget = waited ? rebindAst() : target;
                return await withStatementSnapshot(txManager, session, (readTs) =>
                    planExecutor.explainAnalyzeStatement(curTarget.statement, session, readTs, params)
                );
            });
        }
        return planExecutor.explainStatement(innerBound, params, session);

    } else if (ast.type === 'SELECT_STATEMENT' || ast.type === 'SET_OPERATION' || (boundNode && (boundNode.type === 'BoundSelect' || boundNode.type === 'BoundSetOperation'))) {
        const isBound = boundNode && (boundNode.type === 'BoundSelect' || boundNode.type === 'BoundSetOperation');
        if (isBound) {
            if (execOptions?.portalCursor) {
                return await createBoundSelectPortalCursor({
                    boundNode,
                    rebindAst,
                    planExecutor,
                    lockManager,
                    txManager,
                    gucs,
                    session,
                    params
                });
            }
            const lockRequests = collectBoundTableLocks(boundNode);
            return await withTableLocks({ lockManager, txManager, gucs, session }, lockRequests, async (waited) => {
                const curBound = waited ? rebindAst() : boundNode;
                return await withStatementSnapshot(txManager, session, (readTs) =>
                    planExecutor.executeSelect(curBound, session, readTs, params, execOptions)
                );
            });
        }
        // Fallback for unbound SELECT (shouldn't happen since Binder handles SELECT_STATEMENT)
        throw new ValidationError('SELECT statement was not bound');
    } else {
        throw new ValidationError(`Unsupported statement type: ${ast.type}`, '0A000');
    }
}

/**
 * Graceful shutdown: flush all data to SSTables, truncate WAL, close resources.
 * Called by the server's signal handler on SIGTERM/SIGINT.
 */
export async function shutdown() {
    await _defaultDatabaseManager.closeAll();
}
