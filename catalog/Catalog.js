import { mkdir, readFile } from 'node:fs/promises';
import path from 'path';
import { TableDescriptor } from './TableDescriptor.js';
import { ViewDescriptor } from './ViewDescriptor.js';
import { ColumnDescriptor, serializeDefaultExpr, deserializeDefaultExpr } from './ColumnDescriptor.js';
import { IndexDescriptor } from './IndexDescriptor.js';
import { renameColumnInExpr, renameTableInExpr } from './ExprAstUtils.js';
import { Statistics } from './Statistics.js';
import { SchemaDescriptor } from './SchemaDescriptor.js';
import { FIRST_NORMAL_OID, getWellKnownSchemaOid } from './oid.js';
import { registerVirtualSystemTables, isVirtualSchemaName } from './VirtualSystemTables.js';
import Mutex from '../utils/Mutex.js';
import { writeAll } from '../storage/lsm/VersionSet.js';
import {
    formatManifestLine,
    openManifestHandle,
    replayJsonlManifest,
    writeManifestSnapshotAtomically
} from '../utils/ManifestIo.js';
import {
    PUBLIC_GRANTEE,
    createDefaultPublicSchemaAcl,
    serializeAclMap,
    deserializeAclMap
} from '../execution-engine/AccessControl.js';

/**
 * Creates a catalog error carrying a standard PostgreSQL SQLSTATE code.
 * @param {string} message - Human-readable error message
 * @param {string} sqlState - 5-character PostgreSQL SQLSTATE code
 * @returns {Error}
 */
function catalogError(message, sqlState) {
    const err = new Error(message);
    err.sqlState = sqlState;
    return err;
}

const DEFAULT_CATALOG_MANIFEST_COMPACT_THRESHOLD = 1000;

/**
 * Catalog - Central registry for all database metadata.
 * 
 * Uses manifest-based persistence (like RocksDB/LevelDB) for O(1) startup:
 * - Version edits are appended to MANIFEST file
 * - On startup, replay edits to reconstruct state
 * 
 * State Machine: CLOSED → LOADING → OPEN → CLOSED
 */
export class Catalog {
    static State = Object.freeze({
        CLOSED: 'CLOSED',
        LOADING: 'LOADING',
        OPEN: 'OPEN'
    });

    /**
     * @param {string} dataDir - Base data directory
     * @param {Object} [options={}]
     * @param {number} [options.manifestCompactThreshold=1000] - Appended edit threshold before auto-compacting `MANIFEST`
     */
    constructor(dataDir, options = {}) {
        this.dataDir = dataDir;
        this.manifestPath = path.join(dataDir, 'MANIFEST');
        this.manifestCompactThreshold = options.manifestCompactThreshold ?? DEFAULT_CATALOG_MANIFEST_COMPACT_THRESHOLD;
        this.schemas = new Map();
        this.tables = this.getTablesView();
        this.indexes = new Map();
        this.sequences = new Map();
        this.oidToObject = new Map();
        this.nextOid = FIRST_NORMAL_OID;
        this.pendingOps = new Map();  // Track incomplete DDL operations
        this._incompleteTxDdls = [];
        this.stats = new Statistics();
        this._state = Catalog.State.CLOSED;
        this._manifestHandle = null;
        this._manifestMutex = new Mutex();
        this._sequenceMutex = new Mutex();
        this._editsSinceCompaction = 0;
        this.version = 0;
        this.lastReplicatedLsn = 0n;
        this._onManifestEdit = null;
        this._onAutoAnalyzeNeeded = null;
        /** @type {Set<(event: { type: string, tableKey: string|null }) => void>} */
        this._changeListeners = new Set();
    }

    /**
     * Subscribe to schema and statistics change events emitted after open-catalog edits.
     * Returns an unsubscribe callback for lifecycle cleanup.
     *
     * @param {(event: { type: string, tableKey: string|null }) => void} listener
     * @returns {() => void}
     */
    addChangeListener(listener) {
        if (typeof listener !== 'function') {
            throw new TypeError('Catalog change listener must be a function');
        }
        this._changeListeners.add(listener);
        return () => {
            this._changeListeners.delete(listener);
        };
    }

    /**
     * Unsubscribe a previously registered catalog change listener.
     *
     * @param {(event: { type: string, tableKey: string|null }) => void} listener
     */
    removeChangeListener(listener) {
        this._changeListeners.delete(listener);
    }

    _notifyChangeListeners(event) {
        if (this._state !== Catalog.State.OPEN || this._changeListeners.size === 0) {
            return;
        }
        for (const listener of this._changeListeners) {
            listener(event);
        }
    }

    /**
     * Registers an optional hook invoked whenever a catalog edit is durably appended
     * (used to emit primary replication frames without coupling Catalog to ReplicationManager).
     * @param {((edit: Object) => Promise<void>)|null} hook
     */
    setManifestEditHook(hook) {
        this._onManifestEdit = typeof hook === 'function' ? hook : null;
    }

    get state() {
        return this._state;
    }

    /**
     * Initialize catalog by replaying manifest.
     */
    async open() {
        if (this._state !== Catalog.State.CLOSED) {
            throw new Error(`Cannot open catalog in state ${this._state}`);
        }
        this._state = Catalog.State.LOADING;

        await mkdir(this.dataDir, { recursive: true });

        try {
            this._manifestHandle = await openManifestHandle(this.manifestPath, this.dataDir);
            await this._replayManifest();

            if (!this.schemas.has('public')) {
                await this.createSchema('public');
            }
            registerVirtualSystemTables(this);

            this._state = Catalog.State.OPEN;
        } catch (err) {
            if (this._manifestHandle) {
                await this._manifestHandle.close().catch(() => {});
                this._manifestHandle = null;
            }
            this._state = Catalog.State.CLOSED;
            throw err;
        }
    }

    /**
     * Close catalog and release resources.
     */
    async close() {
        if (this._manifestHandle) {
            await this._manifestHandle.close();
            this._manifestHandle = null;
        }
        this._state = Catalog.State.CLOSED;
    }

    /**
     * Replay manifest file to reconstruct catalog state.
     */
    async _replayManifest() {
        this.schemas.clear();
        this.indexes.clear();
        this.sequences.clear();
        this.oidToObject.clear();
        this.pendingOps.clear();
        this._incompleteTxDdls = [];
        this.nextOid = FIRST_NORMAL_OID;
        this.lastReplicatedLsn = 0n;

        let activeTxDdl = null;
        const { replayedCount } = await replayJsonlManifest(
            this._manifestHandle,
            this.manifestPath,
            (edit) => {
                if (edit.type === 'BEGIN_TX_DDL') {
                    if (activeTxDdl) {
                        this._incompleteTxDdls.push(activeTxDdl.meta);
                    }
                    activeTxDdl = { meta: edit, edits: [] };
                    return;
                }
                if (edit.type === 'END_TX_DDL') {
                    if (activeTxDdl && (edit.txId === undefined || activeTxDdl.meta.txId === edit.txId)) {
                        for (const bufferedEdit of activeTxDdl.edits) {
                            this._applyEdit(bufferedEdit);
                        }
                        activeTxDdl = null;
                    }
                    return;
                }
                if (edit.type === 'ABORT_TX_DDL') {
                    if (activeTxDdl && (edit.txId === undefined || activeTxDdl.meta.txId === edit.txId)) {
                        activeTxDdl = null;
                    }
                    if (edit.txId !== undefined) {
                        this._incompleteTxDdls = this._incompleteTxDdls.filter(m => m.txId !== edit.txId);
                    }
                    return;
                }
                if (activeTxDdl) {
                    activeTxDdl.edits.push(edit);
                    return;
                }
                this._applyEdit(edit);
            },
            { section: 'manifest', label: 'Catalog' }
        );
        if (activeTxDdl) {
            this._incompleteTxDdls.push(activeTxDdl.meta);
        }
        this._editsSinceCompaction = replayedCount;
    }

    /**
     * Allocate the next monotonic OID for a user-created catalog object.
     * @returns {number}
     */
    _allocateOid() {
        const oid = this.nextOid;
        this.nextOid += 1;
        return oid;
    }

    /**
     * Register an object in the OID lookup index and advance nextOid past it
     * so replayed OIDs can never be reissued after a restart.
     * @param {number|null|undefined} oid
     * @param {'schema'|'table'|'index'} type
     * @param {SchemaDescriptor|TableDescriptor|IndexDescriptor} descriptor
     */
    _recordOid(oid, type, descriptor) {
        if (oid !== null && oid !== undefined) {
            this.oidToObject.set(oid, { type, descriptor });
            if (oid >= this.nextOid) {
                this.nextOid = oid + 1;
            }
        }
    }

    /**
     * Look up a catalog object by its OID in O(1) time.
     * @param {number} oid - Object identifier
     * @returns {{ type: 'schema'|'table'|'index', descriptor: SchemaDescriptor|TableDescriptor|IndexDescriptor }|null}
     */
    getObjectByOid(oid) {
        return this.oidToObject.get(oid) ?? null;
    }

    /**
     * Apply a version edit to in-memory state.
     * @param {Object} edit - Version edit object
     */
    _applyEdit(edit) {
        if (edit._replLsn !== undefined && edit._replLsn !== null) {
            const replLsn = BigInt(edit._replLsn);
            if (replLsn > this.lastReplicatedLsn) {
                this.lastReplicatedLsn = replLsn;
            }
        }
        let droppedIndexTableName = null;
        switch (edit.type) {
            case 'REPL_LSN': {
                if (edit.lsn !== undefined && edit.lsn !== null) {
                    const replLsn = BigInt(edit.lsn);
                    if (replLsn > this.lastReplicatedLsn) {
                        this.lastReplicatedLsn = replLsn;
                    }
                }
                break;
            }
            case 'NEXT_OID': {
                if (typeof edit.nextOid === 'number' && edit.nextOid > this.nextOid) {
                    this.nextOid = edit.nextOid;
                }
                break;
            }
            case 'CREATE_SCHEMA': {
                const oid = edit.oid ?? getWellKnownSchemaOid(edit.name) ?? this._allocateOid();
                const hasExplicitAcl = edit.acl !== undefined;
                const schema = new SchemaDescriptor(edit.name, new Map(), oid, false, new Map(), {
                    owner: edit.owner || 'postgres',
                    acl: hasExplicitAcl
                        ? edit.acl
                        : (edit.name === 'public' ? createDefaultPublicSchemaAcl() : null),
                    grantOptions: edit.grantOptions ?? null,
                    aclModified: Boolean(edit.aclModified)
                });
                this.schemas.set(edit.name, schema);
                this._recordOid(oid, 'schema', schema);
                break;
            }
            case 'ALTER_SCHEMA_OWNER': {
                const schema = this.schemas.get(edit.name);
                if (schema && !schema.isVirtual) {
                    schema.owner = edit.owner;
                }
                break;
            }
            case 'ALTER_TABLE_OWNER': {
                const schema = this.schemas.get(edit.schema ?? 'public');
                const table = schema?.tables.get(edit.name);
                if (table && !table.isVirtual) {
                    table.owner = edit.owner;
                }
                break;
            }
            case 'ALTER_VIEW_OWNER': {
                const schema = this.schemas.get(edit.schema ?? 'public');
                const view = schema?.views?.get(edit.name);
                if (view) {
                    view.owner = edit.owner;
                }
                break;
            }
            case 'UPDATE_ACL': {
                const aclMap = deserializeAclMap(edit.acl);
                const grantOptMap = deserializeAclMap(edit.grantOptions);
                if (edit.objectType === 'SCHEMA') {
                    const schema = this.schemas.get(edit.name);
                    if (schema && !schema.isVirtual) {
                        schema.acl = aclMap;
                        schema.grantOptions = grantOptMap;
                        schema.aclModified = true;
                    }
                } else if (edit.objectType === 'TABLE') {
                    const schema = this.schemas.get(edit.schema ?? 'public');
                    const table = schema?.tables.get(edit.name);
                    if (table && !table.isVirtual) {
                        table.acl = aclMap;
                        table.grantOptions = grantOptMap;
                    }
                } else if (edit.objectType === 'VIEW') {
                    const schema = this.schemas.get(edit.schema ?? 'public');
                    const view = schema?.views?.get(edit.name);
                    if (view) {
                        view.acl = aclMap;
                        view.grantOptions = grantOptMap;
                    }
                }
                break;
            }
            case 'DROP_SCHEMA': {
                const schema = this.schemas.get(edit.name);
                if (schema) {
                    for (const table of schema.tables.values()) {
                        for (const [indexName, index] of table.indexes.entries()) {
                            this.indexes.delete(this._indexKey(indexName, edit.name));
                            if (index.oid !== null && index.oid !== undefined) {
                                this.oidToObject.delete(index.oid);
                            }
                        }
                        if (table.oid !== null && table.oid !== undefined) {
                            this.oidToObject.delete(table.oid);
                        }
                        for (const col of table.columns) {
                            if (col.isSerial) {
                                this.sequences.delete(col.sequenceName || `${edit.name}.${table.name}_${col.name}_seq`);
                            }
                        }
                        this.stats.dropTable(`${edit.name}.${table.name}`);
                    }
                    for (const view of schema.views.values()) {
                        if (view.oid !== null && view.oid !== undefined) {
                            this.oidToObject.delete(view.oid);
                        }
                    }
                    if (schema.oid !== null && schema.oid !== undefined) {
                        this.oidToObject.delete(schema.oid);
                    }
                this.schemas.delete(edit.name);
                const pendingSchemaDrop = this.pendingOps.get(`schema:${edit.name}`);
                if (pendingSchemaDrop) {
                    pendingSchemaDrop.droppedLogical = true;
                }
            }
            break;
            }
            case 'CREATE_TABLE': {
                const schemaName = edit.schema ?? 'public';
                let schema = this.schemas.get(schemaName);
                if (!schema) {
                    const schemaOid = getWellKnownSchemaOid(schemaName) ?? this._allocateOid();
                    schema = new SchemaDescriptor(schemaName, new Map(), schemaOid);
                    this.schemas.set(schemaName, schema);
                    this._recordOid(schemaOid, 'schema', schema);
                }
                const columns = edit.columns.map(c => ColumnDescriptor.fromJSON(c));
                const oid = edit.oid ?? this._allocateOid();
                const primaryKeyColumns = Array.isArray(edit.primaryKeyColumns)
                    ? edit.primaryKeyColumns
                    : (edit.primaryKey ? [edit.primaryKey] : columns.filter(c => c.primaryKey).map(c => c.name));
                const table = new TableDescriptor(edit.name, columns, edit.primaryKey ?? null, schemaName, oid, false, {
                    primaryKeyColumns,
                    primaryKeyConstraintName: edit.primaryKeyConstraintName ?? null,
                    foreignKeys: edit.foreignKeys ?? [],
                    checkConstraints: edit.checkConstraints ?? [],
                    owner: edit.owner || 'postgres',
                    acl: edit.acl ?? null,
                    grantOptions: edit.grantOptions ?? null
                });
                schema.tables.set(edit.name, table);
                this._recordOid(oid, 'table', table);
                for (const col of columns) {
                    if (col.isSerial) {
                        const seqKey = col.sequenceName || `${schemaName}.${edit.name}_${col.name}_seq`;
                        if (!this.sequences.has(seqKey)) {
                            this.sequences.set(seqKey, { value: 1n, isCalled: false });
                        }
                    }
                }
                this.stats.initTable(`${schemaName}.${edit.name}`);
                break;
            }
            case 'CREATE_VIEW': {
                const schemaName = edit.schema ?? 'public';
                let schema = this.schemas.get(schemaName);
                if (!schema) {
                    const schemaOid = getWellKnownSchemaOid(schemaName) ?? this._allocateOid();
                    schema = new SchemaDescriptor(schemaName, new Map(), schemaOid);
                    this.schemas.set(schemaName, schema);
                    this._recordOid(schemaOid, 'schema', schema);
                }
                const existing = schema.views.get(edit.name);
                const columns = (edit.columns || []).map(c => ColumnDescriptor.fromJSON(c));
                const oid = edit.oid ?? existing?.oid ?? this._allocateOid();
                const view = new ViewDescriptor(
                    edit.name,
                    edit.querySql,
                    columns,
                    schemaName,
                    oid,
                    edit.columnAliases ?? null,
                    {
                        owner: edit.owner || existing?.owner || 'postgres',
                        acl: edit.acl !== undefined ? edit.acl : (existing?.acl ?? null),
                        grantOptions: edit.grantOptions !== undefined ? edit.grantOptions : (existing?.grantOptions ?? null)
                    }
                );
                schema.views.set(edit.name, view);
                this._recordOid(oid, 'view', view);
                break;
            }
            case 'DROP_VIEW': {
                const schemaName = edit.schema ?? 'public';
                const schema = this.schemas.get(schemaName);
                if (schema) {
                    const view = schema.views.get(edit.name);
                    if (view) {
                        if (view.oid !== null && view.oid !== undefined) {
                            this.oidToObject.delete(view.oid);
                        }
                        schema.views.delete(edit.name);
                    }
                }
                break;
            }
            case 'SET_SEQUENCE': {
                this.sequences.set(edit.name, {
                    value: BigInt(edit.value),
                    isCalled: Boolean(edit.isCalled)
                });
                break;
            }
            case 'UPDATE_TABLE_CONSTRAINTS': {
                const schemaName = edit.schema ?? 'public';
                const schema = this.schemas.get(schemaName);
                if (schema) {
                    const table = schema.tables.get(edit.name);
                    if (table) {
                        if (edit.foreignKeys !== undefined) {
                            table.foreignKeys = edit.foreignKeys.map(fk => ({
                                name: fk.name,
                                columns: [...fk.columns],
                                refSchema: fk.refSchema ?? schemaName,
                                refTable: fk.refTable,
                                refColumns: [...fk.refColumns],
                                onDelete: fk.onDelete ?? 'NO ACTION',
                                onUpdate: fk.onUpdate ?? 'NO ACTION',
                                ...(fk.deferrable ? { deferrable: true } : {}),
                                ...(fk.initiallyDeferred ? { initiallyDeferred: true } : {})
                            }));
                        }
                        if (edit.primaryKeyColumns !== undefined) {
                            const pkCols = [...edit.primaryKeyColumns];
                            const pkSet = new Set(pkCols);
                            table.primaryKeyColumns = pkCols;
                            table.primaryKey = edit.primaryKey !== undefined
                                ? edit.primaryKey
                                : (pkCols.length === 1 ? pkCols[0] : null);
                            // ColumnDescriptor instances are frozen, so rebuild modified column descriptors
                            table.columns = table.columns.map(col => {
                                const isPkCol = pkSet.has(col.name);
                                return new ColumnDescriptor({
                                    ...col.toJSON(),
                                    notNull: isPkCol ? true : col.notNull,
                                    primaryKey: isPkCol && pkCols.length === 1
                                });
                            });
                            this.pendingOps.delete(`alter_pk:${schemaName}.${edit.name}`);
                        }
                        if (edit.primaryKeyConstraintName !== undefined) {
                            table.primaryKeyConstraintName = edit.primaryKeyConstraintName;
                        }
                        if (edit.checkConstraints !== undefined) {
                            table.checkConstraints = edit.checkConstraints.map(cc => ({
                                name: cc.name,
                                expression: deserializeDefaultExpr(cc.expression)
                            }));
                        }
                    }
                }
                break;
            }
            case 'ALTER_ADD_COLUMN': {
                const schemaName = edit.schema ?? 'public';
                const table = this.schemas.get(schemaName)?.tables.get(edit.name);
                if (table && !table.columns.some(c => c.name === edit.column.name)) {
                    const col = ColumnDescriptor.fromJSON(edit.column);
                    table.columns.push(col);
                    if (col.isSerial) {
                        const seqKey = col.sequenceName || `${schemaName}.${table.name}_${col.name}_seq`;
                        if (!this.sequences.has(seqKey)) {
                            this.sequences.set(seqKey, { value: 1n, isCalled: false });
                        }
                    }
                }
                break;
            }
            case 'ALTER_DROP_COLUMN': {
                const schemaName = edit.schema ?? 'public';
                const table = this.schemas.get(schemaName)?.tables.get(edit.name);
                if (table) {
                    const droppedCol = table.getColumn(edit.columnName);
                    if (droppedCol) {
                        if (droppedCol.isSerial) {
                            this.sequences.delete(
                                droppedCol.sequenceName || `${schemaName}.${table.name}_${droppedCol.name}_seq`
                            );
                        }
                        table.columns = table.columns.filter(c => c.name !== edit.columnName);
                        // Rebuild check constraint objects without cached bound expressions because column indices shifted
                        table.checkConstraints = (table.checkConstraints || []).map(cc => ({
                            name: cc.name,
                            expression: cc.expression
                        }));
                    }
                }
                break;
            }
            case 'ALTER_COLUMN_TYPE': {
                const schemaName = edit.schema ?? 'public';
                const table = this.schemas.get(schemaName)?.tables.get(edit.name);
                if (table) {
                    const idx = table.columns.findIndex(c => c.name === edit.columnName);
                    if (idx !== -1) {
                        table.columns[idx] = ColumnDescriptor.fromJSON(edit.column);
                        table.checkConstraints = (table.checkConstraints || []).map(cc => ({
                            name: cc.name,
                            expression: cc.expression
                        }));
                    }
                }
                break;
            }
            case 'ALTER_COLUMN_DEFAULT': {
                const schemaName = edit.schema ?? 'public';
                const table = this.schemas.get(schemaName)?.tables.get(edit.name);
                if (table) {
                    const idx = table.columns.findIndex(c => c.name === edit.columnName);
                    if (idx !== -1) {
                        const prevJson = table.columns[idx].toJSON();
                        delete prevJson.hasDefault;
                        delete prevJson.defaultExpr;
                        delete prevJson.default;
                        if (!edit.hasDefault) {
                            // Clearing default on a SERIAL column disables automatic sequence allocation on INSERT
                            delete prevJson.isSerial;
                            delete prevJson.sequenceName;
                        }
                        table.columns[idx] = new ColumnDescriptor({
                            ...prevJson,
                            ...(edit.hasDefault ? { hasDefault: true, defaultExpr: edit.defaultExpr } : {})
                        });
                    }
                }
                break;
            }
            case 'ALTER_COLUMN_NOT_NULL': {
                const schemaName = edit.schema ?? 'public';
                const table = this.schemas.get(schemaName)?.tables.get(edit.name);
                if (table) {
                    const idx = table.columns.findIndex(c => c.name === edit.columnName);
                    if (idx !== -1) {
                        table.columns[idx] = new ColumnDescriptor({
                            ...table.columns[idx].toJSON(),
                            notNull: Boolean(edit.notNull)
                        });
                    }
                }
                break;
            }
            case 'ALTER_RENAME_COLUMN': {
                const schemaName = edit.schema ?? 'public';
                const table = this.schemas.get(schemaName)?.tables.get(edit.name);
                const { oldColumnName, newColumnName } = edit;
                if (table && oldColumnName !== newColumnName && table.getColumn(oldColumnName) && !table.getColumn(newColumnName)) {
                    table.columns = table.columns.map(col => (
                        col.name === oldColumnName
                            ? new ColumnDescriptor({ ...col.toJSON(), name: newColumnName })
                            : col
                    ));
                    if (table.primaryKey === oldColumnName) {
                        table.primaryKey = newColumnName;
                    }
                    if (Array.isArray(table.primaryKeyColumns)) {
                        table.primaryKeyColumns = table.primaryKeyColumns.map(c => (c === oldColumnName ? newColumnName : c));
                    }
                    table.foreignKeys = (table.foreignKeys || []).map(fk => ({
                        ...fk,
                        columns: fk.columns.map(c => (c === oldColumnName ? newColumnName : c)),
                        refColumns: ((fk.refSchema ?? schemaName) === schemaName && fk.refTable === table.name)
                            ? fk.refColumns.map(c => (c === oldColumnName ? newColumnName : c))
                            : [...fk.refColumns]
                    }));
                    // Update incoming FK references on other tables pointing to this renamed column
                    for (const otherSchema of this.schemas.values()) {
                        if (otherSchema.isVirtual) continue;
                        for (const otherTable of otherSchema.tables.values()) {
                            if (otherTable === table) continue;
                            let changed = false;
                            const nextFks = (otherTable.foreignKeys || []).map(fk => {
                                if ((fk.refSchema ?? otherSchema.name) === schemaName && fk.refTable === table.name && fk.refColumns.includes(oldColumnName)) {
                                    changed = true;
                                    return {
                                        ...fk,
                                        refColumns: fk.refColumns.map(c => (c === oldColumnName ? newColumnName : c))
                                    };
                                }
                                return fk;
                            });
                            if (changed) {
                                otherTable.foreignKeys = nextFks;
                            }
                        }
                    }
                    table.checkConstraints = (table.checkConstraints || []).map(cc => ({
                        name: cc.name,
                        expression: renameColumnInExpr(cc.expression, oldColumnName, newColumnName)
                    }));
                    for (const [idxName, idxDesc] of table.indexes.entries()) {
                        const updatedIdx = new IndexDescriptor({
                            ...idxDesc.toJSON(),
                            columns: idxDesc.columns.map(c => (c === oldColumnName ? newColumnName : c)),
                            includeColumns: (idxDesc.includeColumns || []).map(c => (c === oldColumnName ? newColumnName : c))
                        });
                        table.indexes.set(idxName, updatedIdx);
                        this.indexes.set(this._indexKey(idxName, schemaName), updatedIdx);
                        this._recordOid(updatedIdx.oid, 'index', updatedIdx);
                    }
                }
                break;
            }
            case 'ALTER_RENAME_TABLE': {
                const schemaName = edit.schema ?? 'public';
                const schema = this.schemas.get(schemaName);
                const { oldName, newName } = edit;
                const table = schema?.tables.get(oldName);
                if (table && oldName !== newName && !schema.tables.has(newName)) {
                    schema.tables.delete(oldName);
                    table.name = newName;
                    schema.tables.set(newName, table);
                    this._recordOid(table.oid, 'table', table);
                    for (const [idxName, idxDesc] of table.indexes.entries()) {
                        const updatedIdx = new IndexDescriptor({
                            ...idxDesc.toJSON(),
                            tableName: newName
                        });
                        table.indexes.set(idxName, updatedIdx);
                        this.indexes.set(this._indexKey(idxName, schemaName), updatedIdx);
                        this._recordOid(updatedIdx.oid, 'index', updatedIdx);
                    }
                    // Rewrite all FKs (including self-references) targeting this renamed table
                    for (const otherSchema of this.schemas.values()) {
                        if (otherSchema.isVirtual) continue;
                        for (const otherTable of otherSchema.tables.values()) {
                            let changed = false;
                            const nextFks = (otherTable.foreignKeys || []).map(fk => {
                                if ((fk.refSchema ?? otherSchema.name) === schemaName && fk.refTable === oldName) {
                                    changed = true;
                                    return { ...fk, refTable: newName };
                                }
                                return fk;
                            });
                            if (changed) {
                                otherTable.foreignKeys = nextFks;
                            }
                        }
                    }
                    table.checkConstraints = (table.checkConstraints || []).map(cc => ({
                        name: cc.name,
                        expression: renameTableInExpr(cc.expression, oldName, newName)
                    }));
                    this.stats.renameTable(`${schemaName}.${oldName}`, `${schemaName}.${newName}`);
                }
                break;
            }
            case 'ALTER_ADD_CONSTRAINT': {
                const schemaName = edit.schema ?? 'public';
                const table = this.schemas.get(schemaName)?.tables.get(edit.name);
                if (table && edit.constraint) {
                    if (edit.constraintType === 'CHECK') {
                        if (!(table.checkConstraints || []).some(cc => cc.name === edit.constraint.name)) {
                            table.checkConstraints = [
                                ...(table.checkConstraints || []),
                                {
                                    name: edit.constraint.name,
                                    expression: deserializeDefaultExpr(edit.constraint.expression)
                                }
                            ];
                        }
                    } else if (edit.constraintType === 'FOREIGN_KEY') {
                        if (!(table.foreignKeys || []).some(fk => fk.name === edit.constraint.name)) {
                            const fk = edit.constraint;
                            table.foreignKeys = [
                                ...(table.foreignKeys || []),
                                {
                                    name: fk.name,
                                    columns: [...fk.columns],
                                    refSchema: fk.refSchema ?? schemaName,
                                    refTable: fk.refTable,
                                    refColumns: [...fk.refColumns],
                                    onDelete: fk.onDelete ?? 'NO ACTION',
                                    onUpdate: fk.onUpdate ?? 'NO ACTION',
                                    ...(fk.deferrable ? { deferrable: true } : {}),
                                    ...(fk.initiallyDeferred ? { initiallyDeferred: true } : {})
                                }
                            ];
                        }
                    }
                }
                break;
            }
            case 'ALTER_DROP_CONSTRAINT': {
                const schemaName = edit.schema ?? 'public';
                const table = this.schemas.get(schemaName)?.tables.get(edit.name);
                if (table) {
                    if (edit.constraintType === 'CHECK') {
                        table.checkConstraints = (table.checkConstraints || []).filter(cc => cc.name !== edit.constraintName);
                    } else if (edit.constraintType === 'FOREIGN_KEY') {
                        table.foreignKeys = (table.foreignKeys || []).filter(fk => fk.name !== edit.constraintName);
                    } else if (edit.constraintType === 'PRIMARY_KEY') {
                        table.primaryKey = null;
                        table.primaryKeyColumns = [];
                        table.primaryKeyConstraintName = null;
                        table.columns = table.columns.map(col => (
                            col.primaryKey
                                ? new ColumnDescriptor({ ...col.toJSON(), primaryKey: false })
                                : col
                        ));
                    }
                }
                break;
            }
            case 'DROP_TABLE': {
                const schemaName = edit.schema ?? 'public';
                const schema = this.schemas.get(schemaName);
                if (schema) {
                    const table = schema.tables.get(edit.name);
                    if (table) {
                        for (const [indexName, index] of table.indexes.entries()) {
                            this.indexes.delete(this._indexKey(indexName, schemaName));
                            if (index.oid !== null && index.oid !== undefined) {
                                this.oidToObject.delete(index.oid);
                            }
                        }
                        if (table.oid !== null && table.oid !== undefined) {
                            this.oidToObject.delete(table.oid);
                        }
                        for (const col of table.columns) {
                            if (col.isSerial) {
                                this.sequences.delete(col.sequenceName || `${schemaName}.${table.name}_${col.name}_seq`);
                            }
                        }
                        schema.tables.delete(edit.name);
                    }
                }
                this.stats.dropTable(`${schemaName}.${edit.name}`);
                const pendingTableDrop = this.pendingOps.get(`drop_table:${schemaName}.${edit.name}`);
                if (pendingTableDrop) {
                    pendingTableDrop.droppedLogical = true;
                }
                break;
            }
            case 'STATS_SNAPSHOT': {
                this.stats.loadSnapshot(edit.counts);
                break;
            }
            case 'COLUMN_STATS_SNAPSHOT': {
                this.stats.loadColumnStatsSnapshot(edit.columnStats);
                break;
            }
            case 'CREATE_INDEX': {
                const schemaName = edit.schema ?? edit.index?.schema ?? 'public';
                const indexData = edit.index.oid !== null && edit.index.oid !== undefined
                    ? { ...edit.index, schema: schemaName }
                    : { ...edit.index, schema: schemaName, oid: this._allocateOid() };
                const index = IndexDescriptor.fromJSON(indexData);
                const key = this._indexKey(index.name, schemaName);
                this.indexes.set(key, index);
                this._recordOid(index.oid, 'index', index);
                const schema = this.schemas.get(schemaName);
                if (schema) {
                    const table = schema.tables.get(index.tableName);
                    if (table) {
                        table.addIndex(index);
                    }
                }
                // Clear any pending op for this index
                this.pendingOps.delete(key);
                break;
            }
            case 'DROP_INDEX': {
                const schemaName = edit.schema ?? 'public';
                const key = this._indexKey(edit.name, schemaName);
                const index = this.indexes.get(key);
                droppedIndexTableName = index?.tableName ?? null;
                if (index) {
                    const schema = this.schemas.get(schemaName);
                    if (schema) {
                        const table = schema.tables.get(index.tableName);
                        if (table) {
                            table.removeIndex(index.name);
                        }
                    }
                    if (index.oid !== null && index.oid !== undefined) {
                        this.oidToObject.delete(index.oid);
                    }
                    this.indexes.delete(key);
                }
                // Clear any pending op for this index
                this.pendingOps.delete(key);
                break;
            }
            case 'BEGIN_CREATE_INDEX': {
                const schemaName = edit.schema ?? edit.indexDef?.schema ?? 'public';
                const key = this._indexKey(edit.name, schemaName);
                this.pendingOps.set(key, {
                    type: 'CREATE',
                    name: edit.name,
                    schema: schemaName,
                    indexDef: edit.indexDef
                });
                break;
            }
            case 'BEGIN_DROP_INDEX': {
                const schemaName = edit.schema ?? 'public';
                const key = this._indexKey(edit.name, schemaName);
                this.pendingOps.set(key, {
                    type: 'DROP',
                    name: edit.name,
                    schema: schemaName
                });
                break;
            }
            case 'BEGIN_DROP_SCHEMA': {
                this.pendingOps.set(`schema:${edit.name}`, {
                    type: 'DROP_SCHEMA',
                    schemaName: edit.name,
                    indexNames: edit.indexNames || [],
                    beforeTs: edit.beforeTs ?? null,
                    droppedLogical: false
                });
                break;
            }
            case 'END_DROP_SCHEMA': {
                this.pendingOps.delete(`schema:${edit.name}`);
                break;
            }
            case 'BEGIN_DROP_TABLE': {
                const schemaName = edit.schema ?? 'public';
                this.pendingOps.set(`drop_table:${schemaName}.${edit.name}`, {
                    type: 'DROP_TABLE',
                    schema: schemaName,
                    name: edit.name,
                    indexNames: edit.indexNames || [],
                    beforeTs: edit.beforeTs ?? null,
                    droppedLogical: false
                });
                break;
            }
            case 'END_DROP_TABLE': {
                const schemaName = edit.schema ?? 'public';
                this.pendingOps.delete(`drop_table:${schemaName}.${edit.name}`);
                break;
            }
            case 'BEGIN_ALTER_PK': {
                const schemaName = edit.schema ?? 'public';
                this.pendingOps.set(`alter_pk:${schemaName}.${edit.name}`, {
                    type: 'ALTER_PK',
                    schema: schemaName,
                    name: edit.name,
                    pkColumns: [...(edit.pkColumns || [])],
                    constraintName: edit.constraintName ?? null
                });
                break;
            }
            case 'END_ALTER_PK': {
                const schemaName = edit.schema ?? 'public';
                this.pendingOps.delete(`alter_pk:${schemaName}.${edit.name}`);
                break;
            }
        }

        if (this._state === Catalog.State.OPEN) {
            this.version += 1;
            switch (edit.type) {
                case 'CREATE_TABLE':
                case 'DROP_TABLE':
                case 'UPDATE_TABLE_CONSTRAINTS':
                case 'ALTER_ADD_COLUMN':
                case 'ALTER_DROP_COLUMN':
                case 'ALTER_COLUMN_TYPE':
                case 'ALTER_COLUMN_DEFAULT':
                case 'ALTER_COLUMN_NOT_NULL':
                case 'ALTER_ADD_CONSTRAINT':
                case 'ALTER_DROP_CONSTRAINT':
                    this._notifyChangeListeners({
                        type: edit.type,
                        tableKey: `${edit.schema ?? 'public'}.${edit.name}`
                    });
                    break;
                case 'ALTER_RENAME_COLUMN':
                case 'ALTER_RENAME_TABLE':
                    this._notifyChangeListeners({
                        type: edit.type,
                        tableKey: null
                    });
                    break;
                case 'CREATE_INDEX':
                    this._notifyChangeListeners({
                        type: 'CREATE_INDEX',
                        tableKey: `${edit.schema ?? edit.index?.schema ?? 'public'}.${edit.index.tableName}`
                    });
                    break;
                case 'DROP_INDEX':
                    this._notifyChangeListeners({
                        type: 'DROP_INDEX',
                        tableKey: droppedIndexTableName
                            ? `${edit.schema ?? 'public'}.${droppedIndexTableName}`
                            : null
                    });
                    break;
                case 'CREATE_VIEW':
                case 'DROP_VIEW':
                case 'CREATE_SCHEMA':
                case 'DROP_SCHEMA':
                case 'STATS_SNAPSHOT':
                case 'COLUMN_STATS_SNAPSHOT':
                    this._notifyChangeListeners({
                        type: edit.type,
                        tableKey: null
                    });
                    break;
                default:
                    break;
            }
        }
    }

    /**
     * Append a version edit to manifest with fsync for durability.
     * @param {Object} edit - Version edit object
     * @param {Object} [options={}]
     * @param {boolean} [options.skipReplication=false] - Skip emitting edit to primary replication log
     */
    async _appendEdit(edit, options = {}) {
        await this._manifestMutex.runExclusive(async () => {
            const lineBuf = formatManifestLine(edit);
            await writeAll(this._manifestHandle, lineBuf, `MANIFEST in ${this.dataDir}`);
            await this._manifestHandle.sync();
            this._editsSinceCompaction += 1;
        });
        if (!options.skipReplication && this._onManifestEdit) {
            await this._onManifestEdit(edit);
        }
    }

    async _maybeCompactManifest() {
        if (
            this._state !== Catalog.State.OPEN ||
            this.manifestCompactThreshold <= 0 ||
            this._editsSinceCompaction < this.manifestCompactThreshold
        ) {
            return;
        }
        await this._manifestMutex.runExclusive(async () => {
            if (
                this._state === Catalog.State.OPEN &&
                this.manifestCompactThreshold > 0 &&
                this._editsSinceCompaction >= this.manifestCompactThreshold
            ) {
                await this._compactManifestUnlocked();
            }
        });
    }

    async _commitEdit(edit, options = {}) {
        await this._appendEdit(edit, options);
        this._applyEdit(edit);
        await this._maybeCompactManifest();
    }

    /**
     * Checks whether a replicated catalog edit has already taken effect in memory so crash
     * recovery or reconnect replays remain idempotent without writing duplicate MANIFEST records
     * or clobbering existing objects/sequences.
     * @param {Object} edit - Version edit object
     * @returns {boolean}
     * @private
     */
    _isReplicatedEditAlreadyApplied(edit) {
        if (!edit || typeof edit !== 'object') {
            return true;
        }
        switch (edit.type) {
            case 'REPL_LSN':
                return edit.lsn !== undefined && BigInt(edit.lsn) <= this.lastReplicatedLsn;
            case 'NEXT_OID':
                return typeof edit.nextOid === 'number' && edit.nextOid <= this.nextOid;
            case 'CREATE_SCHEMA':
                return this.schemas.has(edit.name);
            case 'DROP_SCHEMA':
                return !this.schemas.has(edit.name);
            case 'ALTER_SCHEMA_OWNER': {
                const schema = this.schemas.get(edit.name);
                return !schema || schema.owner === edit.owner;
            }
            case 'ALTER_TABLE_OWNER': {
                const table = this.resolveTable(edit.schema ?? 'public', edit.name);
                return !table || table.owner === edit.owner;
            }
            case 'ALTER_VIEW_OWNER': {
                const view = this.resolveView(edit.schema ?? 'public', edit.name);
                return !view || view.owner === edit.owner;
            }
            case 'CREATE_TABLE': {
                const schemaName = edit.schema ?? 'public';
                return Boolean(this.resolveTable(schemaName, edit.name));
            }
            case 'DROP_TABLE': {
                const schemaName = edit.schema ?? 'public';
                return !this.resolveTable(schemaName, edit.name);
            }
            case 'CREATE_VIEW': {
                const schemaName = edit.schema ?? 'public';
                const existing = this.resolveView(schemaName, edit.name);
                if (!existing) {
                    return false;
                }
                const sameAliases = JSON.stringify(existing.columnAliases ?? null) === JSON.stringify(edit.columnAliases ?? null);
                const sameCols = JSON.stringify(existing.columns.map(c => c.toJSON())) === JSON.stringify(edit.columns || []);
                return existing.querySql === edit.querySql &&
                    existing.owner === (edit.owner || existing.owner) &&
                    sameAliases &&
                    sameCols;
            }
            case 'DROP_VIEW': {
                const schemaName = edit.schema ?? 'public';
                return !this.resolveView(schemaName, edit.name);
            }
            case 'SET_SEQUENCE': {
                const seq = this.sequences.get(edit.name);
                if (!seq) return false;
                return seq.value === BigInt(edit.value) && seq.isCalled === Boolean(edit.isCalled);
            }
            case 'CREATE_INDEX': {
                const schemaName = edit.schema ?? edit.index?.schema ?? 'public';
                return this.indexes.has(this._indexKey(edit.index.name, schemaName));
            }
            case 'DROP_INDEX': {
                const schemaName = edit.schema ?? 'public';
                const key = this._indexKey(edit.name, schemaName);
                return !this.indexes.has(key) && !this.pendingOps.has(key);
            }
            case 'BEGIN_CREATE_INDEX': {
                const schemaName = edit.schema ?? edit.indexDef?.schema ?? 'public';
                const key = this._indexKey(edit.name, schemaName);
                return this.indexes.has(key) || this.pendingOps.get(key)?.type === 'CREATE';
            }
            case 'BEGIN_DROP_INDEX': {
                const schemaName = edit.schema ?? 'public';
                const key = this._indexKey(edit.name, schemaName);
                return (!this.indexes.has(key) && !this.pendingOps.has(key)) || this.pendingOps.get(key)?.type === 'DROP';
            }
            case 'BEGIN_DROP_SCHEMA':
                return !this.schemas.has(edit.name) || this.pendingOps.has(`schema:${edit.name}`);
            case 'END_DROP_SCHEMA':
                return !this.pendingOps.has(`schema:${edit.name}`);
            case 'BEGIN_ALTER_PK': {
                const schemaName = edit.schema ?? 'public';
                return this.pendingOps.has(`alter_pk:${schemaName}.${edit.name}`);
            }
            case 'END_ALTER_PK': {
                const schemaName = edit.schema ?? 'public';
                return !this.pendingOps.has(`alter_pk:${schemaName}.${edit.name}`);
            }
            case 'UPDATE_TABLE_CONSTRAINTS': {
                const schemaName = edit.schema ?? 'public';
                const table = this.resolveTable(schemaName, edit.name);
                if (!table) return true;
                if (edit.foreignKeys !== undefined && JSON.stringify(table.foreignKeys) !== JSON.stringify(edit.foreignKeys)) {
                    return false;
                }
                if (edit.primaryKeyColumns !== undefined && JSON.stringify(table.getPrimaryKeyColumns()) !== JSON.stringify(edit.primaryKeyColumns)) {
                    return false;
                }
                if (edit.primaryKeyConstraintName !== undefined && table.primaryKeyConstraintName !== edit.primaryKeyConstraintName) {
                    return false;
                }
                if (edit.checkConstraints !== undefined && JSON.stringify(
                    (table.checkConstraints || []).map(cc => ({ name: cc.name, expression: serializeDefaultExpr(cc.expression) }))
                ) !== JSON.stringify(edit.checkConstraints)) {
                    return false;
                }
                return true;
            }
            case 'ALTER_ADD_COLUMN': {
                const table = this.resolveTable(edit.schema ?? 'public', edit.name);
                return !table || Boolean(table.getColumn(edit.column?.name));
            }
            case 'ALTER_DROP_COLUMN': {
                const table = this.resolveTable(edit.schema ?? 'public', edit.name);
                return !table || !table.getColumn(edit.columnName);
            }
            case 'ALTER_COLUMN_TYPE': {
                const table = this.resolveTable(edit.schema ?? 'public', edit.name);
                if (!table) return true;
                const col = table.getColumn(edit.columnName);
                if (!col) return true;
                const targetJson = ColumnDescriptor.fromJSON(edit.column).toJSON();
                return JSON.stringify(col.toJSON()) === JSON.stringify(targetJson);
            }
            case 'ALTER_COLUMN_DEFAULT': {
                const table = this.resolveTable(edit.schema ?? 'public', edit.name);
                if (!table) return true;
                const col = table.getColumn(edit.columnName);
                if (!col) return true;
                if (col.hasDefault !== Boolean(edit.hasDefault)) return false;
                if (!edit.hasDefault) return !col.isSerial;
                return JSON.stringify(serializeDefaultExpr(col.defaultExpr)) === JSON.stringify(edit.defaultExpr ?? null);
            }
            case 'ALTER_COLUMN_NOT_NULL': {
                const table = this.resolveTable(edit.schema ?? 'public', edit.name);
                if (!table) return true;
                const col = table.getColumn(edit.columnName);
                return !col || col.notNull === Boolean(edit.notNull);
            }
            case 'ALTER_RENAME_COLUMN': {
                const table = this.resolveTable(edit.schema ?? 'public', edit.name);
                return !table || (!table.getColumn(edit.oldColumnName) && Boolean(table.getColumn(edit.newColumnName)));
            }
            case 'ALTER_RENAME_TABLE': {
                const schemaName = edit.schema ?? 'public';
                return !this.resolveTable(schemaName, edit.oldName) && Boolean(this.resolveTable(schemaName, edit.newName));
            }
            case 'ALTER_ADD_CONSTRAINT': {
                const table = this.resolveTable(edit.schema ?? 'public', edit.name);
                if (!table || !edit.constraint) return true;
                if (edit.constraintType === 'CHECK') {
                    return (table.checkConstraints || []).some(cc => cc.name === edit.constraint.name);
                }
                if (edit.constraintType === 'FOREIGN_KEY') {
                    return (table.foreignKeys || []).some(fk => fk.name === edit.constraint.name);
                }
                return false;
            }
            case 'ALTER_DROP_CONSTRAINT': {
                const table = this.resolveTable(edit.schema ?? 'public', edit.name);
                if (!table) return true;
                if (edit.constraintType === 'CHECK') {
                    return !(table.checkConstraints || []).some(cc => cc.name === edit.constraintName);
                }
                if (edit.constraintType === 'FOREIGN_KEY') {
                    return !(table.foreignKeys || []).some(fk => fk.name === edit.constraintName);
                }
                if (edit.constraintType === 'PRIMARY_KEY') {
                    return table.getPrimaryKeyColumns().length === 0;
                }
                return false;
            }
            case 'UPDATE_ACL': {
                const aclStr = JSON.stringify(edit.acl ?? null);
                const grantStr = JSON.stringify(edit.grantOptions ?? null);
                if (edit.objectType === 'SCHEMA') {
                    const s = this.schemas.get(edit.name);
                    if (!s || s.isVirtual) return true;
                    return JSON.stringify(serializeAclMap(s.acl)) === aclStr &&
                        JSON.stringify(serializeAclMap(s.grantOptions)) === grantStr;
                }
                if (edit.objectType === 'TABLE') {
                    const t = this.resolveTable(edit.schema ?? 'public', edit.name);
                    if (!t || t.isVirtual) return true;
                    return JSON.stringify(serializeAclMap(t.acl)) === aclStr &&
                        JSON.stringify(serializeAclMap(t.grantOptions)) === grantStr;
                }
                if (edit.objectType === 'VIEW') {
                    const v = this.resolveView(edit.schema ?? 'public', edit.name);
                    if (!v) return true;
                    return JSON.stringify(serializeAclMap(v.acl)) === aclStr &&
                        JSON.stringify(serializeAclMap(v.grantOptions)) === grantStr;
                }
                return false;
            }
            default:
                return false;
        }
    }

    /**
     * Applies a replicated catalog version edit received from a primary on a standby
     * idempotently and persists it locally without re-emitting a replication event.
     * @param {Object} edit - Version edit object
     * @param {bigint|string|number|null} [lsn=null] - Replication LSN of the enclosing frame
     * @returns {Promise<boolean>} True if applied, false if skipped as already applied
     */
    async applyReplicatedEdit(edit, lsn = null) {
        const lsnBig = (lsn !== null && lsn !== undefined) ? BigInt(lsn) : null;
        if (lsnBig !== null && lsnBig <= this.lastReplicatedLsn) {
            return false;
        }
        if (this._isReplicatedEditAlreadyApplied(edit)) {
            if (lsnBig !== null && lsnBig > this.lastReplicatedLsn) {
                this.lastReplicatedLsn = lsnBig;
            }
            return false;
        }

        const persistedEdit = lsnBig !== null ? { ...edit, _replLsn: lsnBig.toString() } : edit;
        this._applyEdit(persistedEdit);
        await this._appendEdit(persistedEdit, { skipReplication: true });
        await this._maybeCompactManifest();
        return true;
    }

    /**
     * Read raw `MANIFEST` bytes safely under `_manifestMutex` for consistent backup or WAL archive snapshots.
     * @returns {Promise<Buffer|null>}
     */
    async readManifestBytes() {
        return this._manifestMutex.runExclusive(async () => {
            try {
                return await readFile(this.manifestPath);
            } catch (err) {
                if (err.code === 'ENOENT') {
                    return null;
                }
                throw err;
            }
        });
    }

    /**
     * Compact the MANIFEST file into a minimal snapshot of live catalog state.
     * Preserves the monotonic nextOid high-water mark so dropped OIDs are never reused.
     * Uses write + fsync + atomic rename so a crash mid-compaction leaves the old MANIFEST intact.
     */
    async compactManifest() {
        return this._manifestMutex.runExclusive(async () => {
            if (this._state !== Catalog.State.OPEN) {
                throw new Error(`Cannot compact manifest in state ${this._state}`);
            }
            await this._compactManifestUnlocked();
        });
    }

    async _compactManifestUnlocked() {
        const edits = [{ type: 'NEXT_OID', nextOid: this.nextOid }];
        if (this.lastReplicatedLsn > 0n) {
            edits.push({ type: 'REPL_LSN', lsn: this.lastReplicatedLsn.toString() });
        }

        for (const schema of this.schemas.values()) {
            if (schema.isVirtual) continue;
            edits.push({
                type: 'CREATE_SCHEMA',
                name: schema.name,
                oid: schema.oid,
                owner: schema.owner || 'postgres',
                acl: serializeAclMap(schema.acl),
                ...(schema.grantOptions?.size > 0 && { grantOptions: serializeAclMap(schema.grantOptions) }),
                ...(schema.aclModified && { aclModified: true })
            });
            for (const table of schema.tables.values()) {
                const pkCols = table.getPrimaryKeyColumns();
                edits.push({
                    type: 'CREATE_TABLE',
                    schema: schema.name,
                    name: table.name,
                    oid: table.oid,
                    owner: table.owner || 'postgres',
                    ...(table.acl?.size > 0 && { acl: serializeAclMap(table.acl) }),
                    ...(table.grantOptions?.size > 0 && { grantOptions: serializeAclMap(table.grantOptions) }),
                    columns: table.columns.map(c => c.toJSON()),
                    primaryKey: table.primaryKey,
                    ...(pkCols.length > 0 && { primaryKeyColumns: pkCols }),
                    ...(table.primaryKeyConstraintName && { primaryKeyConstraintName: table.primaryKeyConstraintName }),
                    ...(table.foreignKeys.length > 0 && { foreignKeys: table.foreignKeys }),
                    ...(table.checkConstraints.length > 0 && {
                        checkConstraints: table.checkConstraints.map(cc => ({
                            name: cc.name,
                            expression: serializeDefaultExpr(cc.expression)
                        }))
                    })
                });
            }
            for (const view of schema.views.values()) {
                edits.push({
                    type: 'CREATE_VIEW',
                    schema: schema.name,
                    name: view.name,
                    oid: view.oid,
                    owner: view.owner || 'postgres',
                    ...(view.acl?.size > 0 && { acl: serializeAclMap(view.acl) }),
                    ...(view.grantOptions?.size > 0 && { grantOptions: serializeAclMap(view.grantOptions) }),
                    querySql: view.querySql,
                    columns: view.columns.map(c => c.toJSON()),
                    ...(view.columnAliases && { columnAliases: [...view.columnAliases] })
                });
            }
        }

        for (const index of this.indexes.values()) {
            edits.push({
                type: 'CREATE_INDEX',
                schema: index.schema ?? 'public',
                index: index.toJSON()
            });
        }

        for (const [seqName, seq] of this.sequences.entries()) {
            edits.push({
                type: 'SET_SEQUENCE',
                name: seqName,
                value: seq.value.toString(),
                isCalled: seq.isCalled
            });
        }

        const counts = this.stats.getSnapshot();
        if (Object.keys(counts).length > 0) {
            edits.push({ type: 'STATS_SNAPSHOT', counts });
        }
        const columnStats = this.stats.getColumnStatsSnapshot();
        if (Object.keys(columnStats).length > 0) {
            edits.push({ type: 'COLUMN_STATS_SNAPSHOT', columnStats });
        }

        for (const [key, op] of this.pendingOps.entries()) {
            if (op.type === 'CREATE') {
                edits.push({
                    type: 'BEGIN_CREATE_INDEX',
                    schema: op.schema ?? op.indexDef?.schema ?? 'public',
                    name: op.name ?? key,
                    indexDef: op.indexDef
                });
            } else if (op.type === 'DROP') {
                edits.push({
                    type: 'BEGIN_DROP_INDEX',
                    schema: op.schema ?? 'public',
                    name: op.name ?? key
                });
            } else if (op.type === 'DROP_SCHEMA') {
                edits.push({
                    type: 'BEGIN_DROP_SCHEMA',
                    name: op.schemaName,
                    indexNames: op.indexNames,
                    ...(op.beforeTs != null && { beforeTs: op.beforeTs })
                });
            } else if (op.type === 'DROP_TABLE') {
                edits.push({
                    type: 'BEGIN_DROP_TABLE',
                    schema: op.schema ?? 'public',
                    name: op.name,
                    indexNames: op.indexNames || [],
                    ...(op.beforeTs != null && { beforeTs: op.beforeTs })
                });
            } else if (op.type === 'ALTER_PK') {
                edits.push({
                    type: 'BEGIN_ALTER_PK',
                    schema: op.schema ?? 'public',
                    name: op.name,
                    pkColumns: op.pkColumns || [],
                    constraintName: op.constraintName ?? null
                });
            }
        }

        await writeManifestSnapshotAtomically(
            this.manifestPath,
            edits,
            this._manifestHandle,
            this.dataDir,
            (handle) => {
                this._manifestHandle = handle;
            }
        );
        this._editsSinceCompaction = 0;
    }

    // ==================== Statistics ====================

    /**
     * Register a non-blocking callback invoked when a table's committed mutation counter
     * exceeds the auto-ANALYZE threshold.
     * @param {((tableKey: string) => void)|null} hook
     */
    setAutoAnalyzeHook(hook) {
        this._onAutoAnalyzeNeeded = typeof hook === 'function' ? hook : null;
    }

    /**
     * Update row count in memory and track table mutations for deferred auto-ANALYZE.
     * No disk I/O — stats are flushed to manifest only on CHECKPOINT or clean shutdown.
     * @param {string} tableName
     * @param {number} delta - positive for inserts, negative for deletes
     * @param {{ fromAnalyze?: boolean }} [options={}]
     */
    updateStats(tableName, delta, options = {}) {
        if (delta === 0) return;
        if (delta > 0) {
            this.stats.increment(tableName, delta);
        } else {
            this.stats.decrement(tableName, -delta);
        }
        if (!options.fromAnalyze) {
            this.recordTableMutation(tableName, Math.abs(delta));
        }
    }

    /**
     * Record committed row mutations (such as UPDATEs that do not alter row count)
     * and schedule a deferred background ANALYZE when the threshold is exceeded.
     * @param {string} tableName
     * @param {number} count
     */
    recordTableMutation(tableName, count) {
        if (!count || count <= 0) return;
        this.stats.recordMutation(tableName, count);
        if (this._onAutoAnalyzeNeeded && this._state === Catalog.State.OPEN && this.stats.needsAutoAnalyze(tableName)) {
            const key = tableName.includes('.') ? tableName : `public.${tableName}`;
            this._onAutoAnalyzeNeeded(key);
        }
    }

    /**
     * Persist a snapshot of all current row counts and column statistics
     * to the manifest. Called during CHECKPOINT and clean shutdown.
     */
    async flushStats() {
        const counts = this.stats.getSnapshot();
        if (Object.keys(counts).length > 0) {
            await this._appendEdit({ type: 'STATS_SNAPSHOT', counts });
            await this._maybeCompactManifest();
        }
        const columnStats = this.stats.getColumnStatsSnapshot();
        if (Object.keys(columnStats).length > 0) {
            await this._appendEdit({ type: 'COLUMN_STATS_SNAPSHOT', columnStats });
            await this._maybeCompactManifest();
        }
    }

    /**
     * Return the current row count estimate for a table.
     * @param {string} tableName
     * @returns {number}
     */
    getRowCount(tableName) {
        return this.stats.getRowCount(tableName);
    }

    /**
     * Return per-column statistics for a table (populated by ANALYZE).
     * @param {string} tableName
     * @returns {Map<string, { nullFrac: number, nDistinct: number, histogram: Array<number|string> }>}
     */
    getColumnStats(tableName) {
        return this.stats.getColumnStats(tableName);
    }

    // ==================== Schema Operations ====================

    /**
     * Create a new schema.
     * @param {string} name - Schema name
     * @param {Object} [options={}] - Ownership and ACL metadata
     * @returns {Promise<SchemaDescriptor>}
     */
    async createSchema(name, options = {}) {
        if (name.startsWith('rel_') || isVirtualSchemaName(name)) {
            throw catalogError(`Cannot create reserved system schema '${name}'`, '42939');
        }
        if (this.schemas.has(name)) {
            throw catalogError(`Schema ${name} already exists`, '42P06');
        }

        const oid = getWellKnownSchemaOid(name) ?? this._allocateOid();
        const defaultAcl = options.acl !== undefined
            ? options.acl
            : (name === 'public' ? createDefaultPublicSchemaAcl() : new Map());
        const edit = {
            type: 'CREATE_SCHEMA',
            name,
            oid,
            owner: options.owner || 'postgres',
            acl: serializeAclMap(defaultAcl instanceof Map ? defaultAcl : deserializeAclMap(defaultAcl)),
            ...(options.aclModified && { aclModified: true })
        };

        await this._commitEdit(edit);

        return this.schemas.get(name);
    }

    /**
     * Drop a schema.
     * @param {string} name - Schema name
     * @param {boolean} [cascade=false] - If true, drop all contained tables; otherwise error if non-empty
     */
    async dropSchema(name, cascade = false) {
        const schema = this.schemas.get(name);
        if (isVirtualSchemaName(name) || schema?.isVirtual) {
            throw catalogError(`Cannot drop system schema ${name}`, '42501');
        }
        if (!schema) {
            throw catalogError(`Schema ${name} doesn't exist`, '3F000');
        }

        if ((schema.tables.size > 0 || schema.views.size > 0) && !cascade) {
            throw catalogError(`Schema ${name} is not empty and cascade is false`, '2BP01');
        }

        if (cascade) {
            for (const viewName of [...schema.views.keys()]) {
                // eslint-disable-next-line no-await-in-loop
                await this.dropView(viewName, false, name);
            }
            for (const tableName of schema.tables.keys()) {
                // eslint-disable-next-line no-await-in-loop
                await this.dropTable(tableName, false, name);
            }
        }

        const edit = {
            type: 'DROP_SCHEMA',
            name
        };

        await this._commitEdit(edit);
    }

    /**
     * Get a schema descriptor by name.
     * @param {string} name - Schema name
     * @returns {SchemaDescriptor|null}
     */
    getSchema(name) {
        return this.schemas.get(name) ?? null;
    }

    /**
     * List schema names.
     * @param {boolean} [includeVirtual=false] - Whether to include built-in virtual schemas
     * @returns {string[]}
     */
    listSchemas(includeVirtual = false) {
        return [...this.schemas.values()]
            .filter(s => includeVirtual || !s.isVirtual)
            .map(s => s.name);
    }

    /**
     * Resolve a table by schema name and table name.
     * @param {string} schemaName - Schema name
     * @param {string} tableName - Table name
     * @returns {TableDescriptor|null}
     */
    resolveTable(schemaName, tableName) {
        const schema = this.schemas.get(schemaName);
        if (!schema) return null;
        return schema.tables.get(tableName) ?? null;
    }

    /**
     * Resolve a table using a search path.
     * @param {string} tableName - Table name
     * @param {string[]} searchPath - Schema search path
     * @returns {{ schema: string, table: TableDescriptor }|null}
     */
    resolveTableBySearchPath(tableName, searchPath) {
        for (const schemaName of searchPath) {
            const table = this.resolveTable(schemaName, tableName);
            if (table) {
                return { schema: schemaName, table };
            }
        }
        return null;
    }

    // ==================== Table Operations ====================

    getTable(name) {
        if (name.includes('.')) {
            const [schema, table] = name.split('.');
            return this.resolveTable(schema, table);
        }
        const resolved = this.resolveTableBySearchPath(name, ['public']);
        return resolved ? resolved.table : null;
    }

    /**
     * Check if table exists in default search path.
     * @param {string} name - Table name
     * @returns {boolean}
     */
    hasTable(name) {
        return this.getTable(name) !== null;
    }

    /**
     * Create a new table.
     * @param {string} schemaOrName - Schema name or Table name
     * @param {string|Object[]} nameOrColumnDefs - Table name or Column definitions
     * @param {Object[]} [columnDefs] - Column definitions if schema is specified
     * @param {Object} [options={}] - Optional constraint metadata (primaryKeyConstraintName, foreignKeys)
     * @returns {Promise<TableDescriptor>}
     */
    async createTable(schemaOrName, nameOrColumnDefs, columnDefs = null, options = {}) {
        let schemaName = 'public';
        let name = schemaOrName;
        let cols = nameOrColumnDefs;

        if (columnDefs !== null) {
            schemaName = schemaOrName;
            name = nameOrColumnDefs;
            cols = columnDefs;
        }

        if (isVirtualSchemaName(schemaName)) {
            throw catalogError(`Cannot create table in system schema ${schemaName}`, '42501');
        }
        const schema = this.schemas.get(schemaName);
        if (!schema) {
            throw catalogError(`Schema ${schemaName} doesn't exist`, '3F000');
        }
        if (schema.tables.has(name) || schema.views.has(name)) {
            throw catalogError(`Table ${name} already exists in schema ${schemaName}`, '42P07');
        }

        const columns = cols.map(c => new ColumnDescriptor(
            c.isSerial
                ? { ...c, notNull: true, sequenceName: c.sequenceName || `${schemaName}.${name}_${c.name}_seq` }
                : c
        ));
        const primaryKeyColumns = Array.isArray(options.primaryKeyColumns) && options.primaryKeyColumns.length > 0
            ? [...options.primaryKeyColumns]
            : columns.filter(c => c.primaryKey).map(c => c.name);
        const primaryKey = primaryKeyColumns.length === 1 ? primaryKeyColumns[0] : null;
        const oid = this._allocateOid();
        const primaryKeyConstraintName = options.primaryKeyConstraintName ?? null;
        const foreignKeys = Array.isArray(options.foreignKeys) ? options.foreignKeys : [];
        const checkConstraints = Array.isArray(options.checkConstraints) ? options.checkConstraints : [];
        const owner = options.owner || 'postgres';
        const aclMap = options.acl instanceof Map ? options.acl : deserializeAclMap(options.acl);
        const grantOptMap = options.grantOptions instanceof Map
            ? options.grantOptions
            : deserializeAclMap(options.grantOptions);

        const edit = {
            type: 'CREATE_TABLE',
            schema: schemaName,
            name,
            oid,
            owner,
            ...(aclMap.size > 0 && { acl: serializeAclMap(aclMap) }),
            ...(grantOptMap.size > 0 && { grantOptions: serializeAclMap(grantOptMap) }),
            columns: columns.map(c => c.toJSON()),
            primaryKey,
            ...(primaryKeyColumns.length > 0 && { primaryKeyColumns }),
            ...(primaryKeyConstraintName && { primaryKeyConstraintName }),
            ...(foreignKeys.length > 0 && { foreignKeys }),
            ...(checkConstraints.length > 0 && {
                checkConstraints: checkConstraints.map(cc => ({
                    name: cc.name,
                    expression: serializeDefaultExpr(cc.expression)
                }))
            })
        };

        await this._commitEdit(edit);

        return schema.tables.get(name);
    }

    /**
     * Persist updated table constraints (primary key metadata and/or foreign keys) in MANIFEST.
     * Clears any pending ALTER_PK marker when primary key columns are applied.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {Object} updates - Constraint updates (`primaryKey`, `primaryKeyColumns`, `primaryKeyConstraintName`, `foreignKeys`)
     */
    async updateTableConstraints(schema, name, updates = {}) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }
        const edit = {
            type: 'UPDATE_TABLE_CONSTRAINTS',
            schema,
            name,
            ...(updates.primaryKey !== undefined && { primaryKey: updates.primaryKey }),
            ...(updates.primaryKeyColumns !== undefined && { primaryKeyColumns: updates.primaryKeyColumns }),
            ...(updates.primaryKeyConstraintName !== undefined && { primaryKeyConstraintName: updates.primaryKeyConstraintName }),
            ...(updates.foreignKeys !== undefined && { foreignKeys: updates.foreignKeys })
        };
        await this._commitEdit(edit);
    }

    /**
     * Persist updated foreign key constraints for an existing table in MANIFEST.
     * Used when DROP TABLE ... CASCADE removes referencing foreign keys from child tables.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {Array<Object>} foreignKeys - Updated foreign key descriptors
     */
    async updateTableForeignKeys(schema, name, foreignKeys) {
        return this.updateTableConstraints(schema, name, { foreignKeys });
    }

    /**
     * Append a new column to an existing table and persist `ALTER_ADD_COLUMN` in MANIFEST.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {ColumnDescriptor|Object} column - Column descriptor to add
     */
    async alterAddColumn(schema, name, column) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }
        const colDesc = column instanceof ColumnDescriptor ? column : new ColumnDescriptor(column);
        await this._commitEdit({
            type: 'ALTER_ADD_COLUMN',
            schema,
            name,
            column: colDesc.toJSON()
        });
    }

    /**
     * Drop a column from an existing table and persist `ALTER_DROP_COLUMN` in MANIFEST.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {string} columnName - Column name to remove
     */
    async alterDropColumn(schema, name, columnName) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }
        await this._commitEdit({
            type: 'ALTER_DROP_COLUMN',
            schema,
            name,
            columnName
        });
    }

    /**
     * Update a column's data type descriptor and persist `ALTER_COLUMN_TYPE` in MANIFEST.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {string} columnName - Column name
     * @param {ColumnDescriptor|Object} updatedColumn - Updated column descriptor
     */
    async alterColumnType(schema, name, columnName, updatedColumn) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }
        const colDesc = updatedColumn instanceof ColumnDescriptor ? updatedColumn : new ColumnDescriptor(updatedColumn);
        await this._commitEdit({
            type: 'ALTER_COLUMN_TYPE',
            schema,
            name,
            columnName,
            column: colDesc.toJSON()
        });
    }

    /**
     * Set or clear a column's DEFAULT expression and persist `ALTER_COLUMN_DEFAULT` in MANIFEST.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {string} columnName - Column name
     * @param {boolean} hasDefault - Whether a default expression is set
     * @param {Object|null} [defaultExpr=null] - Raw default expression AST (or null when dropping)
     */
    async alterColumnDefault(schema, name, columnName, hasDefault, defaultExpr = null) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }
        await this._commitEdit({
            type: 'ALTER_COLUMN_DEFAULT',
            schema,
            name,
            columnName,
            hasDefault: Boolean(hasDefault),
            defaultExpr: hasDefault ? serializeDefaultExpr(defaultExpr) : null
        });
    }

    /**
     * Set or drop a column's NOT NULL flag and persist `ALTER_COLUMN_NOT_NULL` in MANIFEST.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {string} columnName - Column name
     * @param {boolean} notNull - New NOT NULL flag
     */
    async alterColumnNotNull(schema, name, columnName, notNull) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }
        await this._commitEdit({
            type: 'ALTER_COLUMN_NOT_NULL',
            schema,
            name,
            columnName,
            notNull: Boolean(notNull)
        });
    }

    /**
     * Rename a table column across constraints and indexes and persist `ALTER_RENAME_COLUMN`.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {string} oldColumnName - Existing column name
     * @param {string} newColumnName - Target column name
     */
    async alterRenameColumn(schema, name, oldColumnName, newColumnName) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }
        await this._commitEdit({
            type: 'ALTER_RENAME_COLUMN',
            schema,
            name,
            oldColumnName,
            newColumnName
        });
    }

    /**
     * Rename a table and update referencing constraints/indexes, persisting `ALTER_RENAME_TABLE`.
     * @param {string} schema - Schema name
     * @param {string} oldName - Existing table name
     * @param {string} newName - Target table name
     */
    async alterRenameTable(schema, oldName, newName) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(oldName)) {
            throw catalogError(`Table ${oldName} doesn't exist in schema ${schema}`, '42P01');
        }
        if (oldName !== newName && (s.tables.has(newName) || s.views.has(newName))) {
            throw catalogError(`Relation "${newName}" already exists in schema ${schema}`, '42P07');
        }
        await this._commitEdit({
            type: 'ALTER_RENAME_TABLE',
            schema,
            oldName,
            newName
        });
    }

    /**
     * Add a CHECK or FOREIGN KEY constraint to a table and persist `ALTER_ADD_CONSTRAINT`.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {'CHECK'|'FOREIGN_KEY'} constraintType - Constraint category
     * @param {Object} constraint - Constraint descriptor payload
     */
    async alterAddConstraint(schema, name, constraintType, constraint) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }
        const serialized = constraintType === 'CHECK'
            ? { name: constraint.name, expression: serializeDefaultExpr(constraint.expression) }
            : constraint;
        await this._commitEdit({
            type: 'ALTER_ADD_CONSTRAINT',
            schema,
            name,
            constraintType,
            constraint: serialized
        });
    }

    /**
     * Drop a CHECK, FOREIGN_KEY, or PRIMARY_KEY constraint and persist `ALTER_DROP_CONSTRAINT`.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {string} constraintName - Constraint name
     * @param {'CHECK'|'FOREIGN_KEY'|'PRIMARY_KEY'} constraintType - Constraint category
     */
    async alterDropConstraint(schema, name, constraintName, constraintType) {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }
        await this._commitEdit({
            type: 'ALTER_DROP_CONSTRAINT',
            schema,
            name,
            constraintName,
            constraintType
        });
    }

    /**
     * Drop a table.
     * @param {string} name - Table name
     * @param {boolean} [ifExists=false] - Don't error if table doesn't exist
     * @param {string} [schema='public'] - Schema name
     */
    async dropTable(name, ifExists = false, schema = 'public') {
        if (isVirtualSchemaName(schema)) {
            throw catalogError(`Cannot drop table in system schema ${schema}`, '42501');
        }
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            if (ifExists) return;
            throw catalogError(`Table ${name} doesn't exist in schema ${schema}`, '42P01');
        }

        const edit = { type: 'DROP_TABLE', schema, name };
        await this._commitEdit(edit);
    }

    /**
     * List all table names in a schema.
     * @param {string} [schema='public'] - Schema name
     * @returns {string[]}
     */
    listTables(schema = 'public') {
        const s = this.schemas.get(schema);
        return s ? [...s.tables.keys()] : [];
    }

    // ==================== View Operations ====================

    /**
     * Resolve a view by explicit schema name and view name.
     * @param {string} schemaName - Schema name
     * @param {string} viewName - View name
     * @returns {ViewDescriptor|null}
     */
    resolveView(schemaName, viewName) {
        const schema = this.schemas.get(schemaName);
        if (!schema) return null;
        return schema.views.get(viewName) ?? null;
    }

    /**
     * Resolve a view using a search path.
     * @param {string} viewName - View name
     * @param {string[]} searchPath - Schema search path
     * @returns {{ schema: string, view: ViewDescriptor }|null}
     */
    resolveViewBySearchPath(viewName, searchPath) {
        for (const schemaName of searchPath) {
            const view = this.resolveView(schemaName, viewName);
            if (view) {
                return { schema: schemaName, view };
            }
        }
        return null;
    }

    /**
     * Create or replace a SQL view and persist it to MANIFEST.
     * @param {string} schemaName - Schema name
     * @param {string} name - View name
     * @param {string} querySql - Original SQL query defining the view
     * @param {Array<Object|ColumnDescriptor>} columnDefs - Derived output column definitions
     * @param {string[]|null} [columnAliases=null] - Optional explicit column aliases
     * @param {boolean} [orReplace=false] - Whether to replace an existing view
     * @param {boolean} [ifNotExists=false] - Whether to silently succeed if the view already exists
     * @param {Object} [options={}] - Ownership and ACL metadata
     * @returns {Promise<ViewDescriptor>}
     */
    async createView(schemaName, name, querySql, columnDefs, columnAliases = null, orReplace = false, ifNotExists = false, options = {}) {
        if (isVirtualSchemaName(schemaName)) {
            throw catalogError(`Cannot create view in system schema ${schemaName}`, '42501');
        }
        const schema = this.schemas.get(schemaName);
        if (!schema) {
            throw catalogError(`Schema ${schemaName} doesn't exist`, '3F000');
        }
        if (schema.tables.has(name)) {
            throw catalogError(`Relation "${name}" already exists as a table in schema ${schemaName}`, orReplace ? '42809' : '42P07');
        }
        const existing = schema.views.get(name);
        if (existing) {
            if (ifNotExists) {
                return existing;
            }
            if (!orReplace) {
                throw catalogError(`View ${name} already exists in schema ${schemaName}`, '42P07');
            }
        }

        const columns = columnDefs.map(c => (c instanceof ColumnDescriptor ? c : new ColumnDescriptor(c)));
        const oid = existing?.oid ?? this._allocateOid();
        const owner = options.owner || existing?.owner || 'postgres';
        const aclMap = options.acl !== undefined
            ? (options.acl instanceof Map ? options.acl : deserializeAclMap(options.acl))
            : existing?.acl;
        const grantOptMap = options.grantOptions !== undefined
            ? (options.grantOptions instanceof Map ? options.grantOptions : deserializeAclMap(options.grantOptions))
            : existing?.grantOptions;
        const edit = {
            type: 'CREATE_VIEW',
            schema: schemaName,
            name,
            oid,
            owner,
            ...(aclMap?.size > 0 && { acl: serializeAclMap(aclMap) }),
            ...(grantOptMap?.size > 0 && { grantOptions: serializeAclMap(grantOptMap) }),
            querySql,
            columns: columns.map(c => c.toJSON()),
            ...(columnAliases && { columnAliases: [...columnAliases] })
        };

        await this._commitEdit(edit);

        return schema.views.get(name);
    }

    /**
     * Updates the owner of a non-virtual schema and persists the change to MANIFEST.
     * @param {string} schemaName - Target schema name
     * @param {string} newOwner - New owner role name
     */
    async alterSchemaOwner(schemaName, newOwner) {
        const schema = this.schemas.get(schemaName);
        if (isVirtualSchemaName(schemaName) || schema?.isVirtual) {
            throw catalogError(`Cannot modify system schema ${schemaName}`, '42501');
        }
        if (!schema) {
            throw catalogError(`Schema ${schemaName} doesn't exist`, '3F000');
        }
        const edit = { type: 'ALTER_SCHEMA_OWNER', name: schemaName, owner: newOwner };
        await this._commitEdit(edit);
    }

    /**
     * Updates the owner of a non-virtual table and persists the change to MANIFEST.
     * @param {string} schemaName - Owning schema name
     * @param {string} tableName - Target table name
     * @param {string} newOwner - New owner role name
     */
    async alterTableOwner(schemaName, tableName, newOwner) {
        if (isVirtualSchemaName(schemaName)) {
            throw catalogError(`Cannot modify system schema ${schemaName}`, '42501');
        }
        const table = this.resolveTable(schemaName, tableName);
        if (!table) {
            throw catalogError(`Table ${tableName} doesn't exist in schema ${schemaName}`, '42P01');
        }
        const edit = { type: 'ALTER_TABLE_OWNER', schema: schemaName, name: tableName, owner: newOwner };
        await this._commitEdit(edit);
    }

    /**
     * Updates the owner of a view and persists the change to MANIFEST.
     * @param {string} schemaName - Owning schema name
     * @param {string} viewName - Target view name
     * @param {string} newOwner - New owner role name
     */
    async alterViewOwner(schemaName, viewName, newOwner) {
        if (isVirtualSchemaName(schemaName)) {
            throw catalogError(`Cannot modify system schema ${schemaName}`, '42501');
        }
        const view = this.resolveView(schemaName, viewName);
        if (!view) {
            throw catalogError(`View ${viewName} doesn't exist in schema ${schemaName}`, '42P01');
        }
        const edit = { type: 'ALTER_VIEW_OWNER', schema: schemaName, name: viewName, owner: newOwner };
        await this._commitEdit(edit);
    }

    /**
     * Persists an updated ACL and grant-option map for a schema, table, or view to MANIFEST.
     * @param {'SCHEMA'|'TABLE'|'VIEW'} objectType - Object category
     * @param {string|null} schemaName - Owning schema name (ignored for SCHEMA)
     * @param {string} objectName - Object name
     * @param {Map<string, Set<string>>} acl - Updated ACL map
     * @param {Map<string, Set<string>>} grantOptions - Updated grant option map
     */
    async updateObjectAcl(objectType, schemaName, objectName, acl, grantOptions) {
        const edit = {
            type: 'UPDATE_ACL',
            objectType,
            schema: schemaName,
            name: objectName,
            acl: serializeAclMap(acl),
            grantOptions: serializeAclMap(grantOptions)
        };
        await this._commitEdit(edit);
    }

    /**
     * Lists all non-virtual schemas, tables, and views owned by `roleName`.
     * @param {string} roleName - Role name to check ownership for
     * @returns {Array<{ type: 'schema'|'table'|'view', schema: string, name: string }>}
     */
    findObjectsOwnedBy(roleName) {
        const owned = [];
        for (const schema of this.schemas.values()) {
            if (schema.isVirtual) continue;
            if (schema.owner === roleName) {
                owned.push({ type: 'schema', schema: schema.name, name: schema.name });
            }
            for (const table of schema.tables.values()) {
                if (table.owner === roleName) {
                    owned.push({ type: 'table', schema: schema.name, name: table.name });
                }
            }
            for (const view of schema.views.values()) {
                if (view.owner === roleName) {
                    owned.push({ type: 'view', schema: schema.name, name: view.name });
                }
            }
        }
        return owned;
    }

    /**
     * Scrubs all ACL and grant-option entries referencing `roleName` before dropping the role
     * so future roles created with the same name never inherit stale privileges.
     * @param {string} roleName - Dropped role name
     */
    async removeRoleFromAcls(roleName) {
        if (!roleName || roleName === PUBLIC_GRANTEE) {
            return;
        }
        const scrubTarget = async (objectType, schemaName, objectName, descriptor) => {
            const hasAcl = descriptor.acl?.has(roleName);
            const hasGrantOpt = descriptor.grantOptions?.has(roleName);
            if (!hasAcl && !hasGrantOpt) {
                return;
            }
            const nextAcl = deserializeAclMap(descriptor.acl);
            const nextGrantOpt = deserializeAclMap(descriptor.grantOptions);
            nextAcl.delete(roleName);
            nextGrantOpt.delete(roleName);
            await this.updateObjectAcl(objectType, schemaName, objectName, nextAcl, nextGrantOpt);
        };

        for (const schema of this.schemas.values()) {
            if (schema.isVirtual) continue;
            // eslint-disable-next-line no-await-in-loop
            await scrubTarget('SCHEMA', schema.name, schema.name, schema);
            for (const table of schema.tables.values()) {
                // eslint-disable-next-line no-await-in-loop
                await scrubTarget('TABLE', schema.name, table.name, table);
            }
            for (const view of schema.views.values()) {
                // eslint-disable-next-line no-await-in-loop
                await scrubTarget('VIEW', schema.name, view.name, view);
            }
        }
    }

    /**
     * Drop a SQL view and persist the removal to MANIFEST.
     * @param {string} name - View name
     * @param {boolean} [ifExists=false] - Don't error if view doesn't exist
     * @param {string} [schema='public'] - Schema name
     */
    async dropView(name, ifExists = false, schema = 'public') {
        if (isVirtualSchemaName(schema)) {
            throw catalogError(`Cannot drop view in system schema ${schema}`, '42501');
        }
        const s = this.schemas.get(schema);
        if (s && s.tables.has(name)) {
            throw catalogError(`"${name}" is not a view`, '42809');
        }
        if (!s || !s.views.has(name)) {
            if (ifExists) return;
            throw catalogError(`View ${name} doesn't exist in schema ${schema}`, '42P01');
        }

        const edit = { type: 'DROP_VIEW', schema, name };
        await this._commitEdit(edit);
    }

    /**
     * List all view names in a schema.
     * @param {string} [schema='public'] - Schema name
     * @returns {string[]}
     */
    listViews(schema = 'public') {
        const s = this.schemas.get(schema);
        return s ? [...s.views.keys()] : [];
    }

    // ==================== Sequence Operations ====================

    /**
     * Resolves a sequence name (bare or schema-qualified, optionally double-quoted)
     * against the catalog and search path.
     * @param {string} seqName - Sequence name (e.g. 't_id_seq' or 'public.t_id_seq')
     * @param {string[]} [searchPath=['public']] - Schema search path
     * @returns {{ key: string, seq: { value: bigint, isCalled: boolean } } | null}
     */
    resolveSequenceKey(seqName, searchPath = ['public']) {
        const clean = String(seqName).trim();
        const stripQuotes = (part) => part.replace(/^"(.+)"$/, '$1').toLowerCase();
        if (clean.includes('.')) {
            const dotIdx = clean.indexOf('.');
            const schemaPart = stripQuotes(clean.slice(0, dotIdx).trim());
            const namePart = stripQuotes(clean.slice(dotIdx + 1).trim());
            const key = `${schemaPart}.${namePart}`;
            const seq = this.sequences.get(key);
            return seq ? { key, seq } : null;
        }
        const bare = stripQuotes(clean);
        for (const schemaName of searchPath) {
            const key = `${schemaName}.${bare}`;
            const seq = this.sequences.get(key);
            if (seq) {
                return { key, seq };
            }
        }
        return null;
    }

    /**
     * Returns the current sequence metadata without advancing it.
     * @param {string} seqName - Sequence name
     * @param {string[]} [searchPath=['public']] - Schema search path
     * @returns {{ key: string, value: bigint, isCalled: boolean } | null}
     */
    getSequence(seqName, searchPath = ['public']) {
        const resolved = this.resolveSequenceKey(seqName, searchPath);
        if (!resolved) return null;
        return { key: resolved.key, value: resolved.seq.value, isCalled: resolved.seq.isCalled };
    }

    /**
     * Advances a sequence and persists its new high-water mark to MANIFEST
     * so restarts never reuse allocated IDs.
     * @param {string} seqName - Sequence name
     * @param {string[]} [searchPath=['public']] - Schema search path
     * @returns {Promise<{ key: string, value: bigint }>}
     */
    async nextval(seqName, searchPath = ['public']) {
        return this._sequenceMutex.runExclusive(async () => {
            const resolved = this.resolveSequenceKey(seqName, searchPath);
            if (!resolved) {
                throw catalogError(`relation "${seqName}" does not exist`, '42P01');
            }
            const { key, seq } = resolved;
            const nextValue = seq.isCalled ? seq.value + 1n : seq.value;
            const edit = {
                type: 'SET_SEQUENCE',
                name: key,
                value: nextValue.toString(),
                isCalled: true
            };
            await this._commitEdit(edit);
            return { key, value: nextValue };
        });
    }

    /**
     * Sets a sequence's current value and `isCalled` flag, persisting the change to MANIFEST.
     * @param {string} seqName - Sequence name
     * @param {number|bigint} nextVal - New sequence value
     * @param {boolean} [isCalled=true] - Whether the value has already been returned
     * @param {string[]} [searchPath=['public']] - Schema search path
     * @returns {Promise<{ key: string, value: bigint }>}
     */
    async setval(seqName, nextVal, isCalled = true, searchPath = ['public']) {
        return this._sequenceMutex.runExclusive(async () => {
            const resolved = this.resolveSequenceKey(seqName, searchPath);
            if (!resolved) {
                throw catalogError(`relation "${seqName}" does not exist`, '42P01');
            }
            const { key } = resolved;
            const valBigInt = typeof nextVal === 'bigint' ? nextVal : BigInt(Math.trunc(Number(nextVal)));
            const edit = {
                type: 'SET_SEQUENCE',
                name: key,
                value: valBigInt.toString(),
                isCalled: Boolean(isCalled)
            };
            await this._commitEdit(edit);
            return { key, value: valBigInt };
        });
    }

    // ==================== Index Operations ====================

    /**
     * Build the schema-scoped lookup key for an index.
     * @param {string} name - Index name (bare or schema-qualified)
     * @param {string} [schema='public'] - Schema name when name is unqualified
     * @returns {string}
     */
    _indexKey(name, schema = 'public') {
        if (name.includes('.')) {
            return name;
        }
        return `${schema}.${name}`;
    }

    /**
     * Resolve an index by schema name and index name.
     * @param {string} schemaName - Schema name
     * @param {string} indexName - Index name
     * @returns {IndexDescriptor|null}
     */
    resolveIndex(schemaName, indexName) {
        return this.indexes.get(`${schemaName}.${indexName}`) ?? null;
    }

    /**
     * Resolve an index using a search path.
     * @param {string} indexName - Index name
     * @param {string[]} searchPath - Schema search path
     * @returns {{ schema: string, index: IndexDescriptor }|null}
     */
    resolveIndexBySearchPath(indexName, searchPath) {
        for (const schemaName of searchPath) {
            const index = this.resolveIndex(schemaName, indexName);
            if (index) {
                return { schema: schemaName, index };
            }
        }
        return null;
    }

    /**
     * Get index by name within a schema.
     * @param {string} name - Index name (optionally schema-qualified)
     * @param {string} [schema='public'] - Schema name
     * @returns {IndexDescriptor|null}
     */
    getIndex(name, schema = 'public') {
        return this.indexes.get(this._indexKey(name, schema)) ?? null;
    }

    /**
     * Check if index exists within a schema.
     * @param {string} name - Index name (optionally schema-qualified)
     * @param {string} [schema='public'] - Schema name
     * @returns {boolean}
     */
    hasIndex(name, schema = 'public') {
        return this.indexes.has(this._indexKey(name, schema));
    }

    /**
     * List all indexes in the catalog, or only those belonging to a specific schema.
     * @param {string|null} [schema=null] - Optional schema filter
     * @returns {IndexDescriptor[]}
     */
    listIndexes(schema = null) {
        const all = [...this.indexes.values()];
        if (schema === null) {
            return all;
        }
        return all.filter(idx => (idx.schema ?? 'public') === schema);
    }

    /**
     * Create a new index.
     * @param {Object} indexDef - Index definition from AST
     * @param {Object} [options={}] - Optional replication metadata (`commitTs`)
     * @returns {Promise<IndexDescriptor>}
     */
    async createIndex(indexDef, options = {}) {
        const schemaName = indexDef.schema ?? 'public';
        if (isVirtualSchemaName(schemaName)) {
            throw catalogError(`Cannot create index in system schema ${schemaName}`, '42501');
        }
        const key = this._indexKey(indexDef.name, schemaName);
        if (this.indexes.has(key)) {
            throw catalogError(`Index ${indexDef.name} already exists in schema ${schemaName}`, '42P07');
        }
        const table = this.resolveTable(schemaName, indexDef.tableName);
        if (!table) {
            throw catalogError(`Table ${indexDef.tableName} doesn't exist in schema ${schemaName}`, '42P01');
        }

        const oid = this._allocateOid();
        const index = new IndexDescriptor({ ...indexDef, schema: schemaName, oid });
        const edit = {
            type: 'CREATE_INDEX',
            schema: schemaName,
            index: index.toJSON(),
            ...(Number.isSafeInteger(options.commitTs) && options.commitTs > 0 ? { commitTs: options.commitTs } : {})
        };

        await this._commitEdit(edit);

        return index;
    }

    /**
     * Drop an index.
     * @param {string} name - Index name (optionally schema-qualified)
     * @param {boolean} [ifExists=false] - Don't error if index doesn't exist
     * @param {string} [schema='public'] - Schema name
     */
    async dropIndex(name, ifExists = false, schema = 'public') {
        let schemaName = schema;
        let bareName = name;
        if (name.includes('.')) {
            [schemaName, bareName] = name.split('.');
        }
        if (isVirtualSchemaName(schemaName)) {
            throw catalogError(`Cannot drop index in system schema ${schemaName}`, '42501');
        }
        const key = `${schemaName}.${bareName}`;
        if (!this.indexes.has(key) && !this.pendingOps.has(key)) {
            if (ifExists) return;
            throw catalogError(`Index ${bareName} doesn't exist in schema ${schemaName}`, '42704');
        }

        const edit = { type: 'DROP_INDEX', schema: schemaName, name: bareName };
        await this._commitEdit(edit);
    }

    /**
     * Get all indexes for a table.
     * @param {string} tableName - Table name
     * @param {string} [schema='public'] - Schema name
     * @returns {IndexDescriptor[]}
     */
    getIndexesForTable(tableName, schema = 'public') {
        const table = this.resolveTable(schema, tableName);
        return table ? [...table.indexes.values()] : [];
    }

    // ==================== Pending DDL Operations ====================

    /**
     * Mark an index operation as pending (for crash recovery).
     * @param {string} name - Index name
     * @param {'CREATE'|'DROP'} op - Operation type
     * @param {Object} [indexDef] - Index definition (for CREATE)
     * @param {string|null} [schema] - Schema name (defaults to indexDef.schema or 'public')
     */
    async markIndexPending(name, op, indexDef = null, schema = null) {
        const schemaName = schema ?? indexDef?.schema ?? 'public';
        const edit = op === 'CREATE'
            ? { type: 'BEGIN_CREATE_INDEX', schema: schemaName, name, indexDef }
            : { type: 'BEGIN_DROP_INDEX', schema: schemaName, name };
        await this._commitEdit(edit);
    }

    /**
     * Mark a schema drop operation as pending (for crash recovery).
     * @param {string} name - Schema name
     * @param {string[]} [indexNames] - Index names belonging to the schema
     * @param {number|null} [beforeTs=null] - Exclusive upper timestamp bound for row deletion when recreated in same tx
     */
    async markSchemaDropPending(name, indexNames = [], beforeTs = null) {
        const edit = {
            type: 'BEGIN_DROP_SCHEMA',
            name,
            indexNames,
            ...(beforeTs != null && { beforeTs })
        };
        await this._commitEdit(edit);
    }

    /**
     * Clear a pending schema drop marker once storage cleanup finishes.
     * @param {string} name - Schema name
     */
    async clearSchemaDropPending(name) {
        if (!this.pendingOps.has(`schema:${name}`)) {
            return;
        }
        const edit = { type: 'END_DROP_SCHEMA', name };
        await this._commitEdit(edit);
    }

    /**
     * Mark a table drop operation as pending (for crash recovery of index & row storage cleanup).
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {string[]} [indexNames] - Index names belonging to the table
     * @param {number|null} [beforeTs=null] - Exclusive upper timestamp bound for row deletion when recreated in same tx
     */
    async markTableDropPending(schema, name, indexNames = [], beforeTs = null) {
        const schemaName = schema ?? 'public';
        const edit = {
            type: 'BEGIN_DROP_TABLE',
            schema: schemaName,
            name,
            indexNames,
            ...(beforeTs != null && { beforeTs })
        };
        await this._commitEdit(edit);
    }

    /**
     * Clear a pending table drop marker once index and LSM row cleanup finishes.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     */
    async clearTableDropPending(schema, name) {
        const schemaName = schema ?? 'public';
        if (!this.pendingOps.has(`drop_table:${schemaName}.${name}`)) {
            return;
        }
        const edit = { type: 'END_DROP_TABLE', schema: schemaName, name };
        await this._commitEdit(edit);
    }

    /**
     * Record the start of a multi-step transactional DDL commit in MANIFEST for crash atomicity.
     * @param {{ txId: number, allocatedTs?: number[], createdIndexes?: Array<{ schema: string, name: string }> }} meta
     */
    async beginTxDdl(meta) {
        const edit = {
            type: 'BEGIN_TX_DDL',
            txId: meta.txId,
            allocatedTs: meta.allocatedTs || [],
            createdIndexes: meta.createdIndexes || []
        };
        await this._appendEdit(edit, { skipReplication: true });
    }

    /**
     * Atomically append and fsync a batch of transactional DDL edits terminated by `END_TX_DDL`,
     * apply them to in-memory catalog state, and emit them to the replication/archive hook.
     * @param {number} txId - Transaction identifier matching `beginTxDdl`
     * @param {Array<Object>} edits - Ordered catalog edits to commit atomically
     */
    async commitTxDdlEdits(txId, edits) {
        let preparedEdits = [];
        await this._manifestMutex.runExclusive(async () => {
            preparedEdits = edits.map(edit => {
                if (edit.type === 'CREATE_SCHEMA' && edit.oid === undefined) {
                    return { ...edit, oid: getWellKnownSchemaOid(edit.name) ?? this._allocateOid() };
                }
                if (edit.type === 'CREATE_TABLE' && edit.oid === undefined) {
                    return { ...edit, oid: this._allocateOid() };
                }
                if (edit.type === 'CREATE_VIEW' && edit.oid === undefined) {
                    const existing = this.resolveView(edit.schema ?? 'public', edit.name);
                    return { ...edit, oid: existing?.oid ?? this._allocateOid() };
                }
                if (edit.type === 'CREATE_INDEX' && edit.index && (edit.index.oid === undefined || edit.index.oid === null)) {
                    return { ...edit, index: { ...edit.index, oid: this._allocateOid() } };
                }
                return edit;
            });

            const allLines = [
                ...preparedEdits.map(e => formatManifestLine(e)),
                formatManifestLine({ type: 'END_TX_DDL', txId })
            ];
            const payload = Buffer.concat(allLines);
            await writeAll(this._manifestHandle, payload, `MANIFEST in ${this.dataDir}`);
            await this._manifestHandle.sync();
            this._editsSinceCompaction += allLines.length;

            for (const edit of preparedEdits) {
                this._applyEdit(edit);
            }
        });

        if (this._onManifestEdit) {
            for (const edit of preparedEdits) {
                // eslint-disable-next-line no-await-in-loop
                await this._onManifestEdit(edit);
            }
        }
        await this._maybeCompactManifest();
    }

    /**
     * Record an explicit abort marker for an incomplete `BEGIN_TX_DDL` batch in MANIFEST.
     * @param {number} txId - Incomplete transactional DDL identifier
     */
    async abortTxDdl(txId) {
        this._incompleteTxDdls = this._incompleteTxDdls.filter(m => m.txId !== txId);
        await this._appendEdit({ type: 'ABORT_TX_DDL', txId }, { skipReplication: true });
        await this._maybeCompactManifest();
    }

    /**
     * Return any incomplete `BEGIN_TX_DDL` blocks encountered during manifest replay.
     * @returns {Array<{ txId: number, allocatedTs?: number[], createdIndexes?: Array<{ schema: string, name: string }> }>}
     */
    getIncompleteTxDdls() {
        return [...this._incompleteTxDdls];
    }

    /**
     * Mark an ALTER TABLE ADD PRIMARY KEY migration as pending for crash recovery.
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     * @param {string[]} pkColumns - Ordered primary key column names
     * @param {string|null} [constraintName=null] - Explicit PRIMARY KEY constraint name
     */
    async markAlterPkPending(schema, name, pkColumns, constraintName = null) {
        const schemaName = schema ?? 'public';
        const edit = {
            type: 'BEGIN_ALTER_PK',
            schema: schemaName,
            name,
            pkColumns: [...pkColumns],
            constraintName
        };
        await this._commitEdit(edit);
    }

    /**
     * Clear a pending ALTER_PK marker without updating constraints (used when a
     * pending table was dropped before recovery completed).
     * @param {string} schema - Schema name
     * @param {string} name - Table name
     */
    async clearAlterPkPending(schema, name) {
        const schemaName = schema ?? 'public';
        if (!this.pendingOps.has(`alter_pk:${schemaName}.${name}`)) {
            return;
        }
        const edit = { type: 'END_ALTER_PK', schema: schemaName, name };
        await this._commitEdit(edit);
    }

    /**
     * Get all pending (incomplete) DDL operations.
     * @returns {Array<{key: string, name: string, schema: string, type: 'CREATE'|'DROP'|'DROP_SCHEMA'|'DROP_TABLE'|'ALTER_PK', indexDef?: Object, schemaName?: string, indexNames?: string[], pkColumns?: string[], constraintName?: string|null, beforeTs?: number|null}>}
     */
    getPendingOps() {
        return [...this.pendingOps.entries()].map(([key, op]) => ({
            key,
            name: op.name ?? key,
            schema: op.schema ?? 'public',
            type: op.type,
            indexDef: op.indexDef,
            schemaName: op.schemaName,
            indexNames: op.indexNames,
            pkColumns: op.pkColumns,
            constraintName: op.constraintName,
            beforeTs: op.beforeTs ?? null,
            droppedLogical: Boolean(op.droppedLogical)
        }));
    }

    // ==================== Introspection ====================

    /**
     * Describe a table (columns, primary key, indexes).
     * @param {string} name - Table name
     * @param {string} [schema='public'] - Schema name
     * @returns {Object|null}
     */
    describeTable(name, schema = 'public') {
        const table = this.resolveTable(schema, name);
        if (!table) return null;

        return {
            name: table.name,
            schema: table.schema,
            columns: table.columns.map(c => ({
                name: c.name,
                type: c.dataType,
                notNull: c.notNull,
                primaryKey: c.primaryKey,
                maxLength: c.maxLength,
                precision: c.precision ?? null,
                scale: c.scale ?? null
            })),
            primaryKey: table.primaryKey,
            primaryKeyColumns: table.getPrimaryKeyColumns(),
            primaryKeyConstraintName: table.primaryKeyConstraintName,
            foreignKeys: table.foreignKeys,
            indexes: [...table.indexes.values()].map(i => ({
                name: i.name,
                columns: [...i.columns],
                unique: i.unique
            }))
        };
    }

    getTablesView() {
        const catalog = this;
        return {
            catalog,
            get(name) {
                return catalog.getTable(name);
            },
            has(name) {
                return catalog.hasTable(name);
            },
            keys() {
                const names = [];
                for (const schema of catalog.schemas.values()) {
                    for (const tableName of schema.tables.keys()) {
                        names.push(`${schema.name}.${tableName}`);
                    }
                }
                return names[Symbol.iterator]();
            },
            values() {
                const vals = [];
                for (const schema of catalog.schemas.values()) {
                    for (const table of schema.tables.values()) {
                        vals.push(table);
                    }
                }
                return vals[Symbol.iterator]();
            },
            entries() {
                const entries = [];
                for (const schema of catalog.schemas.values()) {
                    for (const [tableName, table] of schema.tables.entries()) {
                        entries.push([`${schema.name}.${tableName}`, table]);
                    }
                }
                return entries[Symbol.iterator]();
            },
            [Symbol.iterator]() {
                return this.entries();
            }
        };
    }
}
