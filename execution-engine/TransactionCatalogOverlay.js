import { ColumnDescriptor } from '../catalog/ColumnDescriptor.js';
import { IndexDescriptor } from '../catalog/IndexDescriptor.js';
import { SchemaDescriptor } from '../catalog/SchemaDescriptor.js';
import { TableDescriptor } from '../catalog/TableDescriptor.js';
import { advanceSequenceState, validateSequenceSetval } from '../catalog/Catalog.js';
import ValidationError from './errors/ValidationError.js';
import evaluateExpression from './evaluateExpression.js';
import { encodeCompositePrimaryKey, fromStorageRow, serializeKeyValue } from './ValueUtils.js';
import { parseRowKey } from '../storage/lsm/keyUtils.js';

/**
 * Create a blank transaction-local catalog DDL overlay with a monotonic version counter
 * used to cache `createTransactionalCatalogView()` results across statements in the same tx.
 * @returns {{ version: number, ops: Array<Object>, schemas: Map<string, Object>, tables: Map<string, Object>, indexes: Map<string, Object>, sequences: Map<string, Object>, droppedCommittedTables: Set<string>, rewrittenCommittedTables: Set<string> }}
 */
export function createEmptyCatalogOverlay() {
    return {
        version: 0,
        ops: [],
        schemas: new Map(),
        tables: new Map(),
        indexes: new Map(),
        sequences: new Map(),
        types: new Map(),
        droppedCommittedTables: new Set(),
        rewrittenCommittedTables: new Set()
    };
}

/**
 * Increment the monotonic version counter on a transaction's `catalogOverlay` so cached
 * transactional catalog views invalidate on the next lookup.
 * @param {Object|null|undefined} overlay - Transaction catalog overlay
 */
export function bumpCatalogOverlayVersion(overlay) {
    if (overlay && typeof overlay === 'object') {
        overlay.version = (overlay.version ?? 0) + 1;
    }
}

/**
 * Check whether an active transaction holds any uncommitted DDL modifications.
 * @param {Object|null|undefined} tx - Active transaction descriptor
 * @returns {boolean}
 */
export function hasCatalogOverlay(tx) {
    const ov = tx?.catalogOverlay;
    if (!ov) return false;
    return (
        ov.ops.length > 0 ||
        ov.schemas.size > 0 ||
        ov.tables.size > 0 ||
        ov.indexes.size > 0 ||
        ov.sequences.size > 0 ||
        (ov.types?.size ?? 0) > 0 ||
        ov.droppedCommittedTables.size > 0 ||
        (ov.rewrittenCommittedTables?.size ?? 0) > 0
    );
}

/**
 * Deep-clone a `TableDescriptor` so transaction-local mutations (`ALTER`, `indexes`, constraints)
 * never mutate the live committed catalog prior to `COMMIT`.
 * @param {TableDescriptor} table - Source table descriptor
 * @returns {TableDescriptor}
 */
export function cloneTableDescriptor(table) {
    const clonedCols = (table.columns || []).map(c => new ColumnDescriptor(
        typeof c.toJSON === 'function' ? c.toJSON() : { ...c }
    ));
    const cloned = new TableDescriptor(
        table.name,
        clonedCols,
        null,
        table.schema ?? 'public',
        table.oid ?? null,
        Boolean(table.isVirtual),
        {
            primaryKeyColumns: typeof table.getPrimaryKeyColumns === 'function'
                ? table.getPrimaryKeyColumns()
                : (table.primaryKeyColumns || []),
            primaryKeyConstraintName: table.primaryKeyConstraintName ?? null,
            foreignKeys: table.foreignKeys || [],
            checkConstraints: table.checkConstraints || [],
            owner: table.owner || 'postgres',
            acl: table.acl,
            grantOptions: table.grantOptions
        }
    );
    if (table.hasUncommittedPk) {
        cloned.hasUncommittedPk = true;
    }
    if (table.indexes instanceof Map) {
        for (const [idxName, idxDesc] of table.indexes.entries()) {
            cloned.indexes.set(
                idxName,
                new IndexDescriptor({
                    ...(typeof idxDesc.toJSON === 'function' ? idxDesc.toJSON() : idxDesc),
                    isUncommitted: Boolean(idxDesc.isUncommitted)
                })
            );
        }
    }
    return cloned;
}

/**
 * Deep-clone a `SchemaDescriptor`, cloning all member tables and preserving views map references.
 * @param {SchemaDescriptor} schema - Source schema descriptor
 * @returns {SchemaDescriptor}
 */
export function cloneSchemaDescriptor(schema) {
    const clonedTables = new Map();
    for (const [tblName, tblDesc] of (schema.tables || new Map()).entries()) {
        clonedTables.set(tblName, cloneTableDescriptor(tblDesc));
    }
    const clonedViews = new Map(schema.views || []);
    return new SchemaDescriptor(
        schema.name,
        clonedTables,
        schema.oid ?? null,
        Boolean(schema.isVirtual),
        clonedViews,
        {
            owner: schema.owner || 'postgres',
            acl: schema.acl,
            grantOptions: schema.grantOptions,
            aclModified: Boolean(schema.aclModified)
        }
    );
}

/**
 * Deep-clone a transaction's `catalogOverlay` for isolated `SAVEPOINT` and repeatable `ROLLBACK TO SAVEPOINT`.
 * @param {Object|null|undefined} overlay - Source catalogOverlay
 * @returns {Object}
 */
export function cloneCatalogOverlay(overlay) {
    if (!overlay) {
        return createEmptyCatalogOverlay();
    }
    const copy = createEmptyCatalogOverlay();
    copy.version = overlay.version ?? 0;
    copy.ops = overlay.ops.map(op => structuredClone(op));
    for (const [k, entry] of overlay.schemas.entries()) {
        copy.schemas.set(k, {
            ...entry,
            descriptor: entry.descriptor ? cloneSchemaDescriptor(entry.descriptor) : null
        });
    }
    for (const [k, entry] of overlay.tables.entries()) {
        copy.tables.set(k, {
            ...entry,
            descriptor: entry.descriptor ? cloneTableDescriptor(entry.descriptor) : null
        });
    }
    for (const [k, entry] of overlay.indexes.entries()) {
        copy.indexes.set(k, {
            ...entry,
            descriptor: entry.descriptor
                ? new IndexDescriptor({
                    ...(typeof entry.descriptor.toJSON === 'function' ? entry.descriptor.toJSON() : entry.descriptor),
                    isUncommitted: Boolean(entry.descriptor.isUncommitted)
                })
                : null
        });
    }
    for (const [k, seq] of overlay.sequences.entries()) {
        copy.sequences.set(k, { ...seq });
    }
    for (const [k, typeRec] of (overlay.types || new Map()).entries()) {
        copy.types.set(k, {
            ...typeRec,
            ...(Array.isArray(typeRec?.labels) ? { labels: [...typeRec.labels] } : {})
        });
    }
    copy.droppedCommittedTables = new Set(overlay.droppedCommittedTables || []);
    copy.rewrittenCommittedTables = new Set(overlay.rewrittenCommittedTables || []);
    return copy;
}

/**
 * Return the combined set of committed table keys (`schema.table`) whose disk rows
 * must be hidden from `effectiveLsm` because they were dropped or rewritten into `writeOverlay`.
 * @param {Object|null|undefined} catalogOverlay - Transaction catalog overlay
 * @returns {Set<string>}
 */
export function getHiddenCommittedTables(catalogOverlay) {
    const hidden = new Set();
    if (catalogOverlay?.droppedCommittedTables) {
        for (const k of catalogOverlay.droppedCommittedTables) hidden.add(k);
    }
    if (catalogOverlay?.rewrittenCommittedTables) {
        for (const k of catalogOverlay.rewrittenCommittedTables) hidden.add(k);
    }
    return hidden;
}

/**
 * Collect qualified `${schema}.${indexName}` identifiers of committed indexes dropped in the active transaction.
 * @param {Object|null|undefined} catalogOverlay - Transaction catalog overlay
 * @returns {Set<string>}
 */
export function getDroppedIndexNames(catalogOverlay) {
    const dropped = new Set();
    if (!catalogOverlay?.indexes) {
        return dropped;
    }
    for (const [key, entry] of catalogOverlay.indexes.entries()) {
        if (entry.op === 'drop') {
            dropped.add(key);
        }
    }
    return dropped;
}

/**
 * Collect qualified `${schema}.${indexName}` identifiers of committed indexes dropped OR
 * modified (invalidated in-tx) so committed index LSM unique checks defer to overlay checks.
 * @param {Object|null|undefined} catalogOverlay - Transaction catalog overlay
 * @returns {Set<string>}
 */
export function getSupersededIndexNames(catalogOverlay) {
    const superseded = new Set();
    if (!catalogOverlay?.indexes) {
        return superseded;
    }
    for (const [key, entry] of catalogOverlay.indexes.entries()) {
        if (entry.op === 'drop' || entry.op === 'alter') {
            superseded.add(key);
        }
    }
    return superseded;
}

/**
 * Build a read-compatible Catalog facade merging `baseCatalog` with uncommitted `catalogOverlay`
 * and `viewOverlay`, leaving `baseCatalog` strictly untouched until `COMMIT`.
 * @param {import('../catalog/Catalog.js').Catalog} baseCatalog - Committed database catalog
 * @param {Object|null|undefined} catalogOverlay - Uncommitted DDL overlay
 * @param {Map<string, Object>|null|undefined} [viewOverlay=null] - Uncommitted view DDL overlay
 * @returns {Object} Read-only merged catalog view
 */
export function createTransactionalCatalogView(baseCatalog, catalogOverlay, viewOverlay = null) {
    const schemas = new Map();
    for (const [schemaName, schemaDesc] of baseCatalog.schemas.entries()) {
        if (schemaDesc.isVirtual) {
            schemas.set(schemaName, schemaDesc);
        } else {
            schemas.set(schemaName, cloneSchemaDescriptor(schemaDesc));
        }
    }

    if (catalogOverlay?.schemas) {
        for (const [schemaName, entry] of catalogOverlay.schemas.entries()) {
            if (entry.op === 'drop') {
                schemas.delete(schemaName);
            } else if (entry.op === 'create' || entry.op === 'alter') {
                if (entry.op === 'create') {
                    const existingTables = new Map();
                    const existingViews = new Map();
                    schemas.set(schemaName, new SchemaDescriptor(
                        schemaName,
                        existingTables,
                        entry.descriptor?.oid ?? null,
                        false,
                        existingViews,
                        {
                            owner: entry.descriptor?.owner || 'postgres',
                            acl: entry.descriptor?.acl,
                            grantOptions: entry.descriptor?.grantOptions,
                            aclModified: Boolean(entry.descriptor?.aclModified)
                        }
                    ));
                } else {
                    const existing = schemas.get(schemaName);
                    if (existing && entry.descriptor) {
                        existing.owner = entry.descriptor.owner;
                        if (entry.descriptor.acl) existing.acl = entry.descriptor.acl;
                        if (entry.descriptor.grantOptions) existing.grantOptions = entry.descriptor.grantOptions;
                    }
                }
            }
        }
    }

    if (catalogOverlay?.tables) {
        for (const [qualifiedKey, entry] of catalogOverlay.tables.entries()) {
            const dotIdx = qualifiedKey.indexOf('.');
            const schemaName = entry.schemaName ?? qualifiedKey.slice(0, dotIdx);
            const tableName = entry.tableName ?? qualifiedKey.slice(dotIdx + 1);
            const schemaDesc = schemas.get(schemaName);
            if (!schemaDesc) continue;
            if (entry.op === 'drop') {
                schemaDesc.tables.delete(tableName);
            } else if (entry.descriptor) {
                const clonedTable = cloneTableDescriptor(entry.descriptor);
                clonedTable.indexes.clear();
                schemaDesc.tables.set(tableName, clonedTable);
            }
        }
    }

    if (viewOverlay && viewOverlay.size > 0) {
        for (const [qualifiedKey, entry] of viewOverlay.entries()) {
            const dotIdx = qualifiedKey.indexOf('.');
            const schemaName = entry.schemaName ?? qualifiedKey.slice(0, dotIdx);
            const viewName = entry.viewName ?? qualifiedKey.slice(dotIdx + 1);
            const schemaDesc = schemas.get(schemaName);
            if (!schemaDesc) continue;
            if (entry.op === 'drop') {
                schemaDesc.views.delete(viewName);
            } else if (entry.op === 'create' && entry.view) {
                schemaDesc.views.set(viewName, entry.view);
            }
        }
    }

    const indexes = new Map();
    for (const [idxKey, idxDesc] of baseCatalog.indexes.entries()) {
        const idxSchema = idxDesc.schema ?? 'public';
        const schemaDesc = schemas.get(idxSchema);
        const ovIdx = catalogOverlay?.indexes?.get(idxKey);
        if (ovIdx?.op === 'drop' || ovIdx?.op === 'alter') {
            continue;
        }
        if (!schemaDesc || !schemaDesc.tables.has(idxDesc.tableName)) {
            continue;
        }
        const clonedIdx = new IndexDescriptor({
            ...(typeof idxDesc.toJSON === 'function' ? idxDesc.toJSON() : idxDesc),
            isUncommitted: Boolean(idxDesc.isUncommitted)
        });
        indexes.set(idxKey, clonedIdx);
        schemaDesc.tables.get(idxDesc.tableName).addIndex(clonedIdx);
    }

    if (catalogOverlay?.indexes) {
        for (const [idxKey, entry] of catalogOverlay.indexes.entries()) {
            if ((entry.op === 'create' || entry.op === 'alter') && entry.descriptor) {
                const idxSchema = entry.schemaName ?? entry.descriptor.schema ?? 'public';
                const schemaDesc = schemas.get(idxSchema);
                if (!schemaDesc || !schemaDesc.tables.has(entry.descriptor.tableName)) {
                    continue;
                }
                const clonedIdx = new IndexDescriptor({
                    ...(typeof entry.descriptor.toJSON === 'function' ? entry.descriptor.toJSON() : entry.descriptor),
                    isUncommitted: true
                });
                indexes.set(idxKey, clonedIdx);
                schemaDesc.tables.get(entry.descriptor.tableName).addIndex(clonedIdx);
            }
        }
    }

    const getSchema = (name) => schemas.get(name) ?? null;
    const listSchemas = (includeVirtual = false) => {
        const result = [];
        for (const s of schemas.values()) {
            if (includeVirtual || !s.isVirtual) {
                result.push(s.name);
            }
        }
        return result;
    };
    const getSchemasList = () => listSchemas(false);

    const resolveTable = (schemaName, tableName) => {
        const schema = schemas.get(schemaName);
        if (!schema) return null;
        return schema.tables.get(tableName) ?? null;
    };

    const resolveTableBySearchPath = (tableName, searchPath) => {
        for (const schemaName of searchPath) {
            const table = resolveTable(schemaName, tableName);
            if (table) {
                return { schema: schemaName, table };
            }
        }
        return null;
    };

    const getTable = (name) => {
        if (name && name.includes('.')) {
            const dotIdx = name.indexOf('.');
            return resolveTable(name.slice(0, dotIdx), name.slice(dotIdx + 1));
        }
        return resolveTable('public', name);
    };

    const hasTable = (name) => getTable(name) !== null;

    const listTables = (schema = 'public') => {
        const s = schemas.get(schema);
        return s ? Array.from(s.tables.keys()) : [];
    };

    const resolveView = (schemaName, viewName) => {
        const schema = schemas.get(schemaName);
        if (!schema || !schema.views) return null;
        return schema.views.get(viewName) ?? null;
    };

    const resolveViewBySearchPath = (viewName, searchPath) => {
        for (const schemaName of searchPath) {
            const view = resolveView(schemaName, viewName);
            if (view) {
                return { schema: schemaName, view };
            }
        }
        return null;
    };

    const listViews = (schema = 'public') => {
        const s = schemas.get(schema);
        return s && s.views ? Array.from(s.views.keys()) : [];
    };

    const resolveIndex = (schemaName, indexName) => {
        const key = indexName.includes('.') ? indexName : `${schemaName}.${indexName}`;
        return indexes.get(key) ?? null;
    };

    const resolveIndexBySearchPath = (indexName, searchPath) => {
        for (const schemaName of searchPath) {
            const index = resolveIndex(schemaName, indexName);
            if (index) {
                return { schema: schemaName, index };
            }
        }
        return null;
    };

    const getIndex = (name, schema = 'public') => resolveIndex(schema, name);
    const hasIndex = (name, schema = 'public') => getIndex(name, schema) !== null;
    const listIndexes = (schema = null) => {
        const all = Array.from(indexes.values());
        if (!schema) return all;
        return all.filter(idx => (idx.schema ?? 'public') === schema);
    };
    const getIndexesForTable = (tableName, schema = 'public') => {
        const table = resolveTable(schema, tableName);
        if (!table) return [];
        return Array.from(table.indexes.values());
    };

    let view = null;
    const getTablesView = () => ({
        get catalog() {
            return view;
        },
        get(name) {
            return getTable(name) ?? undefined;
        },
        has(name) {
            return hasTable(name);
        },
        *keys() {
            for (const s of schemas.values()) {
                for (const tName of s.tables.keys()) {
                    yield `${s.name}.${tName}`;
                }
            }
        },
        *values() {
            for (const s of schemas.values()) {
                for (const table of s.tables.values()) {
                    yield table;
                }
            }
        },
        *entries() {
            for (const s of schemas.values()) {
                for (const [tName, table] of s.tables.entries()) {
                    yield [`${s.name}.${tName}`, table];
                }
            }
        }
    });

    const resolveSequenceKey = (seqName, searchPath = ['public']) => {
        const ovSeqs = catalogOverlay?.sequences;
        const cleaned = String(seqName).trim();
        const stripQuotes = (part) => part.replace(/^"(.+)"$/, '$1').toLowerCase();
        if (cleaned.includes('.')) {
            const dotIdx = cleaned.indexOf('.');
            const candidate = `${stripQuotes(cleaned.slice(0, dotIdx).trim())}.${stripQuotes(cleaned.slice(dotIdx + 1).trim())}`;
            if (ovSeqs?.has(candidate)) {
                const seq = ovSeqs.get(candidate);
                if (seq?.dropped) return null;
                return { key: candidate, seq, inOverlay: true };
            }
        } else if (ovSeqs) {
            const bare = stripQuotes(cleaned);
            for (const s of searchPath) {
                const candidate = `${s}.${bare}`;
                if (ovSeqs.has(candidate)) {
                    const seq = ovSeqs.get(candidate);
                    if (seq?.dropped) return null;
                    return { key: candidate, seq, inOverlay: true };
                }
            }
        }
        const baseRes = baseCatalog.resolveSequenceKey(seqName, searchPath);
        if (!baseRes) return null;
        if (ovSeqs?.get(baseRes.key)?.dropped) return null;
        return { ...baseRes, inOverlay: false };
    };

    const resolveSequence = (schema, name) => {
        const key = `${schema}.${name}`;
        if (catalogOverlay?.sequences?.has(key)) {
            const seq = catalogOverlay.sequences.get(key);
            return seq?.dropped ? null : { key, seq };
        }
        return baseCatalog.resolveSequence?.(schema, name) ?? null;
    };

    const resolveSequenceBySearchPath = (name, searchPath = ['public']) => {
        for (const schema of searchPath) {
            const res = resolveSequence(schema, name);
            if (res) return { schema, key: res.key, seq: res.seq };
        }
        return null;
    };

    const getSequence = (seqName, searchPath = ['public']) => {
        const resolved = resolveSequenceKey(seqName, searchPath);
        if (!resolved) return null;
        return { key: resolved.key, ...resolved.seq };
    };

    const nextval = async (seqName, searchPath = ['public']) => {
        const resolved = resolveSequenceKey(seqName, searchPath);
        if (resolved?.inOverlay) {
            const nextState = advanceSequenceState(resolved.seq, seqName);
            resolved.seq.value = nextState.value;
            resolved.seq.isCalled = nextState.isCalled;
            return { key: resolved.key, value: nextState.value };
        }
        return baseCatalog.nextval(seqName, searchPath);
    };

    const setval = async (seqName, nextVal, isCalled = true, searchPath = ['public']) => {
        const resolved = resolveSequenceKey(seqName, searchPath);
        if (resolved?.inOverlay) {
            const valBigInt = typeof nextVal === 'bigint' ? nextVal : BigInt(Math.trunc(Number(nextVal)));
            validateSequenceSetval(resolved.seq, valBigInt, seqName);
            resolved.seq.value = valBigInt;
            resolved.seq.isCalled = Boolean(isCalled);
            return { key: resolved.key, value: valBigInt };
        }
        return baseCatalog.setval(seqName, nextVal, isCalled, searchPath);
    };

    const mergedSequences = new Map(baseCatalog.sequences);
    if (catalogOverlay?.sequences) {
        for (const [k, seq] of catalogOverlay.sequences.entries()) {
            if (seq?.dropped) {
                mergedSequences.delete(k);
            } else {
                mergedSequences.set(k, seq);
            }
        }
    }

    const mergedTypes = new Map(baseCatalog.types || []);
    if (catalogOverlay?.types) {
        for (const [k, typeRec] of catalogOverlay.types.entries()) {
            if (typeRec?.dropped) {
                mergedTypes.delete(k);
            } else {
                mergedTypes.set(k, typeRec);
            }
        }
    }

    const getEnumType = (schema, name) => mergedTypes.get(`${schema}.${name}`) ?? null;

    const resolveEnumType = (typeName, searchPath = ['public']) => {
        if (!typeName || typeof typeName !== 'string') return null;
        let clean = typeName.trim();
        if (clean.endsWith('[]')) {
            clean = clean.slice(0, -2).trim();
        }
        const stripQuotes = (part) => part.replace(/^"(.+)"$/, '$1').toLowerCase();
        if (clean.includes('.')) {
            const dotIdx = clean.indexOf('.');
            const schemaPart = stripQuotes(clean.slice(0, dotIdx).trim());
            const namePart = stripQuotes(clean.slice(dotIdx + 1).trim());
            return mergedTypes.get(`${schemaPart}.${namePart}`) ?? null;
        }
        const bare = stripQuotes(clean);
        for (const schema of searchPath) {
            const found = mergedTypes.get(`${schema}.${bare}`);
            if (found) return found;
        }
        return null;
    };

    view = {
        dataDir: baseCatalog.dataDir,
        state: baseCatalog.state,
        schemas,
        indexes,
        stats: baseCatalog.stats,
        oidToObject: baseCatalog.oidToObject,
        sequences: mergedSequences,
        types: mergedTypes,
        tables: getTablesView(),
        listDatabases: baseCatalog.listDatabases,
        getDatabaseMeta: baseCatalog.getDatabaseMeta,
        listRoles: baseCatalog.listRoles,
        getRole: baseCatalog.getRole,
        getDatabaseName: baseCatalog.getDatabaseName,
        listActiveSessions: baseCatalog.listActiveSessions,
        findPidByTxId: baseCatalog.findPidByTxId,
        getLockSnapshot: baseCatalog.getLockSnapshot,
        getLockManager: baseCatalog.getLockManager,
        isTxWaitingOnLock: baseCatalog.isTxWaitingOnLock,
        isSessionWaitingOnAdvisory: baseCatalog.isSessionWaitingOnAdvisory,
        getReplicationStandbys: baseCatalog.getReplicationStandbys,
        getWalReceiverStats: baseCatalog.getWalReceiverStats,
        getReplicationSlots: baseCatalog.getReplicationSlots,
        getReplicationManager: baseCatalog.getReplicationManager,
        getWaitLockType: baseCatalog.getWaitLockType,
        getSchema,
        listSchemas,
        getSchemasList,
        resolveTable,
        resolveTableBySearchPath,
        getTable,
        hasTable,
        listTables,
        resolveView,
        resolveViewBySearchPath,
        listViews,
        resolveIndex,
        resolveIndexBySearchPath,
        getIndex,
        hasIndex,
        listIndexes,
        getIndexesForTable,
        getTablesView,
        resolveSequenceKey,
        resolveSequence,
        resolveSequenceBySearchPath,
        getSequence,
        nextval,
        setval,
        resolveEnumType,
        getEnumType,
        getRowCount: (tableName) => baseCatalog.getRowCount(tableName),
        getColumnStats: (tableName) => baseCatalog.getColumnStats(tableName),
        describeTable: (name, schema = 'public') => baseCatalog.describeTable(name, schema),
        getObjectByOid: (oid) => baseCatalog.getObjectByOid(oid)
    };
    return view;
}

/**
 * Retrieve or build a cached transactional catalog view on `tx` keyed by `baseCatalog.version`,
 * `tx.catalogOverlay.version`, and `tx.viewOverlayVersion`, avoiding repeated deep clones of the
 * full catalog on every statement inside a DDL transaction.
 * @param {import('../catalog/Catalog.js').Catalog} baseCatalog - Committed database catalog
 * @param {Object|null|undefined} tx - Active transaction descriptor
 * @returns {{ view: Object, tablesView: Object, optimizer: Object|null }}
 */
export function getCachedTransactionalCatalogView(baseCatalog, tx) {
    const catalogOverlay = tx?.catalogOverlay ?? null;
    const viewOverlay = tx?.viewOverlay ?? null;
    const baseVersion = baseCatalog?.version ?? 0;
    const overlayVersion = catalogOverlay?.version ?? 0;
    const opsLength = catalogOverlay?.ops?.length ?? 0;
    const viewOverlayVersion = tx?.viewOverlayVersion ?? 0;
    const viewOverlaySize = viewOverlay?.size ?? 0;

    const cached = tx?._cachedCatalogView;
    if (
        cached &&
        cached.baseCatalog === baseCatalog &&
        cached.baseVersion === baseVersion &&
        cached.catalogOverlay === catalogOverlay &&
        cached.overlayVersion === overlayVersion &&
        cached.opsLength === opsLength &&
        cached.viewOverlay === viewOverlay &&
        cached.viewOverlayVersion === viewOverlayVersion &&
        cached.viewOverlaySize === viewOverlaySize
    ) {
        return cached;
    }

    const view = createTransactionalCatalogView(baseCatalog, catalogOverlay, viewOverlay);
    const entry = {
        baseCatalog,
        baseVersion,
        catalogOverlay,
        overlayVersion,
        opsLength,
        viewOverlay,
        viewOverlayVersion,
        viewOverlaySize,
        view,
        tablesView: view.getTablesView(),
        optimizer: null
    };
    if (tx && typeof tx === 'object') {
        tx._cachedCatalogView = entry;
    }
    return entry;
}

/**
 * Wrap `baseLsm` with a transactional filter that hides pre-existing committed disk rows
 * belonging to tables dropped (or dropped and recreated) inside the current transaction.
 * @param {import('../storage/lsm/LSMTree.js').LSMTree} baseLsm - Primary LSMTree instance
 * @param {Set<string>} droppedCommittedTables - Set of `${schema}.${table}` keys
 * @returns {Object} Filtered LSM proxy
 */
export function createOverlayFilteredLsm(baseLsm, droppedCommittedTables) {
    if (!droppedCommittedTables || droppedCommittedTables.size === 0) {
        return baseLsm;
    }

    const isKeyDropped = (key) => {
        const parsed = parseRowKey(key);
        if (!parsed) return false;
        const qualified = `${parsed.schemaName ?? 'public'}.${parsed.tableName}`;
        return droppedCommittedTables.has(qualified);
    };

    return {
        directory: baseLsm.directory,
        getVersionedWithMeta: async (logicalKey, readTs = Infinity) => {
            if (isKeyDropped(logicalKey)) {
                return null;
            }
            return baseLsm.getVersionedWithMeta(logicalKey, readTs);
        },
        getVersioned: async (logicalKey, readTs = Infinity) => {
            if (isKeyDropped(logicalKey)) {
                return null;
            }
            return baseLsm.getVersioned(logicalKey, readTs);
        },
        scanVersioned: async function* scanFiltered(startKey, endKey, readTs = Infinity) {
            for await (const entry of baseLsm.scanVersioned(startKey, endKey, readTs)) {
                if (!isKeyDropped(entry.key)) {
                    yield entry;
                }
            }
        }
    };
}

/**
 * Find a `UNIQUE` constraint violation declared by uncommitted `CREATE INDEX ... UNIQUE` or
 * `CREATE TABLE ... UNIQUE` definitions inside `catalogOverlay`, returning the violating index
 * name and conflicting row's encoded PK if present.
 * @param {Object} params
 * @returns {Promise<{ violated: boolean, indexName: string|null, conflictingPK: string|null }>}
 */
export async function findOverlayUniqueViolation({
    row,
    table,
    schemaName,
    tableName,
    excludeEncodedPk = null,
    catalogOverlay,
    lsm,
    readTs = Infinity,
    txWriteOverlay = null,
    additionalRows = null,
    onlyIndexNames = null
}) {
    if (!catalogOverlay?.indexes || catalogOverlay.indexes.size === 0) {
        return { violated: false, indexName: null, conflictingPK: null };
    }

    const uncommittedUniqueIndexes = [];
    for (const entry of catalogOverlay.indexes.values()) {
        if (
            (entry.op === 'create' || entry.op === 'alter') &&
            entry.descriptor &&
            entry.descriptor.unique &&
            (entry.schemaName ?? entry.descriptor.schema ?? 'public') === schemaName &&
            entry.descriptor.tableName === tableName &&
            (!onlyIndexNames || onlyIndexNames.has(entry.descriptor.name))
        ) {
            uncommittedUniqueIndexes.push(entry.descriptor);
        }
    }
    if (uncommittedUniqueIndexes.length === 0) {
        return { violated: false, indexName: null, conflictingPK: null };
    }

    const evalCols = (table.columns || []).map((c, idx) => ({
        ...c,
        schemaName,
        tableName,
        tableAlias: tableName,
        relativeIndex: idx
    }));
    const matchesIndexWhere = (idxDesc, targetRow) => {
        const wb = idxDesc.whereClause?.bound;
        if (!wb) return true;
        return evaluateExpression(null, wb, targetRow, evalCols) === true;
    };
    const extractIndexVals = (idxDesc, targetRow) => {
        const cols = idxDesc.columns || [];
        const exprs = idxDesc.expressions || null;
        return cols.map((cName, i) => {
            if (cName !== null && cName !== undefined) {
                const cIdx = table.columns.findIndex(c => c.name === cName);
                return cIdx >= 0 ? targetRow[cIdx] : null;
            }
            const eb = exprs?.[i]?.bound;
            return eb ? evaluateExpression(null, eb, targetRow, evalCols) : null;
        });
    };

    // Build visible row list across filtered committed storage, transaction writeOverlay, and batch siblings.
    const visibleByPk = new Map();
    const isCommittedDropped =
        catalogOverlay.droppedCommittedTables?.has(`${schemaName}.${tableName}`) ||
        catalogOverlay.rewrittenCommittedTables?.has(`${schemaName}.${tableName}`);
    if (!isCommittedDropped && lsm) {
        const prefix = `row:${schemaName}.${tableName}:`;
        const endPrefix = `row:${schemaName}.${tableName}:~`;
        for await (const entry of lsm.scanVersioned(prefix, endPrefix, readTs)) {
            const pkPart = entry.key.split(':').slice(2).join(':');
            visibleByPk.set(pkPart, fromStorageRow(entry.value));
        }
    }

    if (txWriteOverlay) {
        for (const ovEntry of txWriteOverlay.values()) {
            if (ovEntry.schemaName === schemaName && ovEntry.tableName === tableName) {
                if (ovEntry.type === 'del') {
                    visibleByPk.delete(ovEntry.encodedPk);
                } else if (ovEntry.type === 'put') {
                    visibleByPk.set(ovEntry.encodedPk, ovEntry.row);
                }
            }
        }
    }

    if (excludeEncodedPk !== null) {
        visibleByPk.delete(excludeEncodedPk);
    }

    const existingEntries = [];
    for (const [encodedPk, existingRow] of visibleByPk.entries()) {
        existingEntries.push({ encodedPk, row: existingRow });
    }
    if (Array.isArray(additionalRows)) {
        for (const extra of additionalRows) {
            if (extra && extra.encodedPk !== excludeEncodedPk) {
                existingEntries.push({ encodedPk: extra.encodedPk ?? null, row: extra.row ?? extra });
            }
        }
    }

    for (const idxDesc of uncommittedUniqueIndexes) {
        if (!matchesIndexWhere(idxDesc, row)) {
            continue;
        }
        const targetVals = extractIndexVals(idxDesc, row);
        if (targetVals.some(v => v === null || v === undefined)) {
            continue;
        }
        const targetKey = serializeKeyValue(targetVals);

        for (const { encodedPk: existingPk, row: existingRow } of existingEntries) {
            if (!matchesIndexWhere(idxDesc, existingRow)) {
                continue;
            }
            const existingVals = extractIndexVals(idxDesc, existingRow);
            if (existingVals.some(v => v === null || v === undefined)) {
                continue;
            }
            if (serializeKeyValue(existingVals) === targetKey) {
                return { violated: true, indexName: idxDesc.name, conflictingPK: existingPk };
            }
        }
    }

    return { violated: false, indexName: null, conflictingPK: null };
}

/**
 * Enforce `UNIQUE` constraints declared by uncommitted `CREATE INDEX ... UNIQUE` or
 * `CREATE TABLE ... UNIQUE` definitions inside `catalogOverlay` against all visible table rows.
 * @param {Object} params
 */
export async function checkOverlayUniqueConstraints(params) {
    const result = await findOverlayUniqueViolation(params);
    if (result.violated) {
        throw new ValidationError(
            `Duplicate key value violates unique constraint on index ${result.indexName}`,
            '23505',
            { schemaName: params.schemaName, tableName: params.tableName, constraintName: result.indexName }
        );
    }
}

/**
 * Validate `ALTER TABLE ... ADD PRIMARY KEY` columns and verify that visible rows satisfy
 * `NOT NULL` and uniqueness before mutating the transaction's catalog overlay.
 * @param {Object} params
 */
export function validatePrimaryKeyColumnsAndRows({ table, pkColumns, constraintName = null, rows = [] }) {
    const existingPk = typeof table.getPrimaryKeyColumns === 'function'
        ? table.getPrimaryKeyColumns()
        : [];
    if (existingPk.length > 0) {
        throw new ValidationError(
            `multiple primary keys for table "${table.name}" are not allowed`,
            '42P16'
        );
    }
    if (!Array.isArray(pkColumns) || pkColumns.length === 0) {
        throw new ValidationError('PRIMARY KEY must specify at least one column', '42601');
    }
    if (constraintName) {
        const conflict =
            (table.foreignKeys || []).some(fk => fk.name === constraintName) ||
            (table.checkConstraints || []).some(cc => cc.name === constraintName);
        if (conflict) {
            throw new ValidationError(
                `constraint "${constraintName}" for relation "${table.name}" already exists`,
                '42710'
            );
        }
    }

    const seenColNames = new Set();
    const pkColIndices = [];
    const pkColDefs = [];
    for (const colName of pkColumns) {
        if (seenColNames.has(colName)) {
            throw new ValidationError(`column "${colName}" appears twice in primary key constraint`, '42701');
        }
        seenColNames.add(colName);
        const colIdx = (table.columns || []).findIndex(c => c.name === colName);
        if (colIdx === -1) {
            throw new ValidationError(`column "${colName}" named in key does not exist`, '42703');
        }
        pkColIndices.push(colIdx);
        pkColDefs.push(table.columns[colIdx]);
    }

    const seenPks = new Set();
    for (const entry of rows) {
        const row = entry.row ?? entry;
        const pkVals = [];
        for (let i = 0; i < pkColIndices.length; i++) {
            const val = row[pkColIndices[i]];
            if (val === null || val === undefined) {
                throw new ValidationError(
                    `column "${pkColumns[i]}" of relation "${table.name}" contains null values`,
                    '23502'
                );
            }
            pkVals.push(val);
        }
        const encoded = encodeCompositePrimaryKey(pkVals, pkColDefs);
        if (seenPks.has(encoded)) {
            throw new ValidationError(
                `could not create unique index "${constraintName || `${table.name}_pkey`}" — duplicate values found`,
                '23505'
            );
        }
        seenPks.add(encoded);
    }

    return { pkColIndices, pkColDefs };
}

/**
 * Validate `CREATE [UNIQUE] INDEX` column references and uniqueness across visible rows.
 * @param {Object} params
 */
export function validateUniqueIndexColumnsAndRows({ indexDef, table, rows = [] }) {
    for (const colName of indexDef.columns || []) {
        if (!colName) continue;
        const colIdx = (table.columns || []).findIndex(c => c.name === colName);
        if (colIdx === -1) {
            throw new ValidationError(`Column "${colName}" does not exist in table "${table.name}"`, '42703');
        }
    }
    for (const incCol of indexDef.includeColumns || []) {
        const incIdx = (table.columns || []).findIndex(c => c.name === incCol);
        if (incIdx === -1) {
            throw new ValidationError(`Column "${incCol}" does not exist in table "${table.name}"`, '42703');
        }
    }

    if (!indexDef.unique) {
        return;
    }

    const evalCols = (table.columns || []).map((c, idx) => ({
        ...c,
        schemaName: table.schema ?? 'public',
        tableName: table.name,
        tableAlias: table.name,
        relativeIndex: idx
    }));
    const whereBound = indexDef.whereClause?.bound ?? null;
    const cols = indexDef.columns || [];
    const exprs = indexDef.expressions || null;

    const seenKeys = new Set();
    for (const entry of rows) {
        const row = entry.row ?? entry;
        if (whereBound && evaluateExpression(null, whereBound, row, evalCols) !== true) {
            continue;
        }
        const vals = cols.map((colName, i) => {
            if (colName !== null && colName !== undefined) {
                const colIdx = (table.columns || []).findIndex(c => c.name === colName);
                return colIdx >= 0 ? row[colIdx] : null;
            }
            const eb = exprs?.[i]?.bound;
            return eb ? evaluateExpression(null, eb, row, evalCols) : null;
        });
        if (vals.some(v => v === null || v === undefined)) {
            continue;
        }
        const serialized = serializeKeyValue(vals);
        if (seenKeys.has(serialized)) {
            throw new ValidationError(
                `could not create unique index "${indexDef.name}" — duplicate values found`,
                '23505'
            );
        }
        seenKeys.add(serialized);
    }
}
