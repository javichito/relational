import { open, mkdir } from 'node:fs/promises';
import path from 'path';
import { TableDescriptor } from './TableDescriptor.js';
import { ColumnDescriptor } from './ColumnDescriptor.js';
import { IndexDescriptor } from './IndexDescriptor.js';
import { Statistics } from './Statistics.js';
import { SchemaDescriptor } from './SchemaDescriptor.js';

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
     */
    constructor(dataDir) {
        this.dataDir = dataDir;
        this.manifestPath = path.join(dataDir, 'MANIFEST');
        this.schemas = new Map();
        this.tables = this.getTablesView();
        this.indexes = new Map();
        this.pendingOps = new Map();  // Track incomplete DDL operations
        this.stats = new Statistics();
        this._state = Catalog.State.CLOSED;
        this._manifestHandle = null;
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
            this._manifestHandle = await open(this.manifestPath, 'a+');
            await this._replayManifest();
            
            if (this.schemas.size === 0) {
                await this.createSchema('public');
            }
            
            this._state = Catalog.State.OPEN;
        } catch (err) {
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
        const content = await this._manifestHandle.readFile('utf8');
        if (!content.trim()) return;

        const lines = content.trim().split('\n');
        for (const line of lines) {
            if (!line.trim()) continue;
            try {
                const edit = JSON.parse(line);
                this._applyEdit(edit);
            } catch {
                // Skip malformed lines (crash tolerance)
                console.error('Catalog: skipping malformed manifest line');
            }
        }
    }

    /**
     * Apply a version edit to in-memory state.
     * @param {Object} edit - Version edit object
     */
    _applyEdit(edit) {
        switch (edit.type) {
            case 'CREATE_SCHEMA': {
                const schema = new SchemaDescriptor(edit.name);
                this.schemas.set(edit.name, schema);
                break;
            }
            case 'DROP_SCHEMA': {
                const schema = this.schemas.get(edit.name);
                if (schema) {
                    for (const table of schema.tables.values()) {
                        for (const indexName of table.indexes.keys()) {
                            this.indexes.delete(indexName);
                        }
                        this.stats.dropTable(`${edit.name}.${table.name}`);
                    }
                    this.schemas.delete(edit.name);
                }
                break;
            }
            case 'CREATE_TABLE': {
                const schemaName = edit.schema ?? 'public';
                let schema = this.schemas.get(schemaName);
                if (!schema) {
                    schema = new SchemaDescriptor(schemaName);
                    this.schemas.set(schemaName, schema);
                }
                const columns = edit.columns.map(c => ColumnDescriptor.fromJSON(c));
                const table = new TableDescriptor(edit.name, columns, edit.primaryKey, schemaName);
                schema.tables.set(edit.name, table);
                this.stats.initTable(`${schemaName}.${edit.name}`);
                break;
            }
            case 'DROP_TABLE': {
                const schemaName = edit.schema ?? 'public';
                const schema = this.schemas.get(schemaName);
                if (schema) {
                    const table = schema.tables.get(edit.name);
                    if (table) {
                        for (const indexName of table.indexes.keys()) {
                            this.indexes.delete(indexName);
                        }
                        schema.tables.delete(edit.name);
                    }
                }
                this.stats.dropTable(`${schemaName}.${edit.name}`);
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
                const index = IndexDescriptor.fromJSON(edit.index);
                this.indexes.set(index.name, index);
                const schemaName = index.schema ?? 'public';
                const schema = this.schemas.get(schemaName);
                if (schema) {
                    const table = schema.tables.get(index.tableName);
                    if (table) {
                        table.addIndex(index);
                    }
                }
                // Clear any pending op for this index
                this.pendingOps.delete(index.name);
                break;
            }
            case 'DROP_INDEX': {
                const index = this.indexes.get(edit.name);
                if (index) {
                    const schemaName = index.schema ?? 'public';
                    const schema = this.schemas.get(schemaName);
                    if (schema) {
                        const table = schema.tables.get(index.tableName);
                        if (table) {
                            table.removeIndex(edit.name);
                        }
                    }
                    this.indexes.delete(edit.name);
                }
                // Clear any pending op for this index
                this.pendingOps.delete(edit.name);
                break;
            }
            case 'BEGIN_CREATE_INDEX': {
                this.pendingOps.set(edit.name, { type: 'CREATE', indexDef: edit.indexDef });
                break;
            }
            case 'BEGIN_DROP_INDEX': {
                this.pendingOps.set(edit.name, { type: 'DROP' });
                break;
            }
            case 'BEGIN_DROP_SCHEMA': {
                this.pendingOps.set(`schema:${edit.name}`, {
                    type: 'DROP_SCHEMA',
                    schemaName: edit.name,
                    indexNames: edit.indexNames || []
                });
                break;
            }
            case 'END_DROP_SCHEMA': {
                this.pendingOps.delete(`schema:${edit.name}`);
                break;
            }
        }
    }

    /**
     * Append a version edit to manifest with fsync for durability.
     * @param {Object} edit - Version edit object
     */
    async _appendEdit(edit) {
        const line = JSON.stringify(edit) + '\n';
        await this._manifestHandle.write(line);
        await this._manifestHandle.sync();
    }

    // ==================== Statistics ====================

    /**
     * Update row count in memory. No disk I/O — stats are flushed to manifest
     * only on CHECKPOINT or clean shutdown, like PostgreSQL's approach.
     * @param {string} tableName
     * @param {number} delta - positive for inserts, negative for deletes
     */
    updateStats(tableName, delta) {
        if (delta === 0) return;
        if (delta > 0) {
            this.stats.increment(tableName, delta);
        } else {
            this.stats.decrement(tableName, -delta);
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
        }
        const columnStats = this.stats.getColumnStatsSnapshot();
        if (Object.keys(columnStats).length > 0) {
            await this._appendEdit({ type: 'COLUMN_STATS_SNAPSHOT', columnStats });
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
     * @returns {Promise<SchemaDescriptor>}
     */
    async createSchema(name) {
        if (name.startsWith('rel_')) {
            throw new Error(`Schema name cannot start with reserved prefix 'rel_'`);
        }
        if (this.schemas.has(name)) {
            throw new Error(`Schema ${name} already exists`);
        }

        const edit = {
            type: 'CREATE_SCHEMA',
            name
        };

        await this._appendEdit(edit);
        this._applyEdit(edit);

        return this.schemas.get(name);
    }

    /**
     * Drop a schema.
     * @param {string} name - Schema name
     * @param {boolean} [cascade=false] - If true, drop all contained tables; otherwise error if non-empty
     */
    async dropSchema(name, cascade = false) {
        const schema = this.schemas.get(name);
        if (!schema) {
            throw new Error(`Schema ${name} doesn't exist`);
        }

        if (schema.tables.size > 0 && !cascade) {
            throw new Error(`Schema ${name} is not empty and cascade is false`);
        }

        if (cascade) {
            for (const tableName of schema.tables.keys()) {
                // eslint-disable-next-line no-await-in-loop
                await this.dropTable(tableName, false, name);
            }
        }

        const edit = {
            type: 'DROP_SCHEMA',
            name
        };

        await this._appendEdit(edit);
        this._applyEdit(edit);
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
     * List all schema names.
     * @returns {string[]}
     */
    listSchemas() {
        return [...this.schemas.keys()];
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
     * @returns {Promise<TableDescriptor>}
     */
    async createTable(schemaOrName, nameOrColumnDefs, columnDefs = null) {
        let schemaName = 'public';
        let name = schemaOrName;
        let cols = nameOrColumnDefs;

        if (columnDefs !== null) {
            schemaName = schemaOrName;
            name = nameOrColumnDefs;
            cols = columnDefs;
        }

        const schema = this.schemas.get(schemaName);
        if (!schema) {
            throw new Error(`Schema ${schemaName} doesn't exist`);
        }
        if (schema.tables.has(name)) {
            throw new Error(`Table ${name} already exists in schema ${schemaName}`);
        }

        const columns = cols.map(c => new ColumnDescriptor(c));
        const pkCol = columns.find(c => c.primaryKey);
        const primaryKey = pkCol?.name ?? null;

        const edit = {
            type: 'CREATE_TABLE',
            schema: schemaName,
            name,
            columns: columns.map(c => c.toJSON()),
            primaryKey
        };

        await this._appendEdit(edit);
        this._applyEdit(edit);

        return schema.tables.get(name);
    }

    /**
     * Drop a table.
     * @param {string} name - Table name
     * @param {boolean} [ifExists=false] - Don't error if table doesn't exist
     * @param {string} [schema='public'] - Schema name
     */
    async dropTable(name, ifExists = false, schema = 'public') {
        const s = this.schemas.get(schema);
        if (!s || !s.tables.has(name)) {
            if (ifExists) return;
            throw new Error(`Table ${name} doesn't exist in schema ${schema}`);
        }

        const edit = { type: 'DROP_TABLE', schema, name };
        await this._appendEdit(edit);
        this._applyEdit(edit);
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

    // ==================== Index Operations ====================

    /**
     * Get index by name.
     * @param {string} name - Index name
     * @returns {IndexDescriptor|null}
     */
    getIndex(name) {
        return this.indexes.get(name) ?? null;
    }

    /**
     * Check if index exists.
     * @param {string} name - Index name
     * @returns {boolean}
     */
    hasIndex(name) {
        return this.indexes.has(name);
    }

    /**
     * Create a new index.
     * @param {Object} indexDef - Index definition from AST
     * @returns {Promise<IndexDescriptor>}
     */
    async createIndex(indexDef) {
        if (this.indexes.has(indexDef.name)) {
            throw new Error(`Index ${indexDef.name} already exists`);
        }
        const schemaName = indexDef.schema ?? 'public';
        const table = this.resolveTable(schemaName, indexDef.tableName);
        if (!table) {
            throw new Error(`Table ${indexDef.tableName} doesn't exist in schema ${schemaName}`);
        }

        const index = new IndexDescriptor({ ...indexDef, schema: schemaName });
        const edit = {
            type: 'CREATE_INDEX',
            index: index.toJSON()
        };

        await this._appendEdit(edit);
        this._applyEdit(edit);

        return index;
    }

    /**
     * Drop an index.
     * @param {string} name - Index name
     * @param {boolean} [ifExists=false] - Don't error if index doesn't exist
     */
    async dropIndex(name, ifExists = false) {
        if (!this.indexes.has(name)) {
            if (ifExists) return;
            throw new Error(`Index ${name} doesn't exist`);
        }

        const edit = { type: 'DROP_INDEX', name };
        await this._appendEdit(edit);
        this._applyEdit(edit);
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
     */
    async markIndexPending(name, op, indexDef = null) {
        const edit = op === 'CREATE'
            ? { type: 'BEGIN_CREATE_INDEX', name, indexDef }
            : { type: 'BEGIN_DROP_INDEX', name };
        await this._appendEdit(edit);
        this._applyEdit(edit);
    }

    /**
     * Mark a schema drop operation as pending (for crash recovery).
     * @param {string} name - Schema name
     * @param {string[]} [indexNames] - Index names belonging to the schema
     */
    async markSchemaDropPending(name, indexNames = []) {
        const edit = { type: 'BEGIN_DROP_SCHEMA', name, indexNames };
        await this._appendEdit(edit);
        this._applyEdit(edit);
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
        await this._appendEdit(edit);
        this._applyEdit(edit);
    }

    /**
     * Get all pending (incomplete) DDL operations.
     * @returns {Array<{name: string, type: 'CREATE'|'DROP'|'DROP_SCHEMA', indexDef?: Object, schemaName?: string, indexNames?: string[]}>}
     */
    getPendingOps() {
        return [...this.pendingOps.entries()].map(([name, op]) => ({
            name,
            type: op.type,
            indexDef: op.indexDef,
            schemaName: op.schemaName,
            indexNames: op.indexNames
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
                maxLength: c.maxLength
            })),
            primaryKey: table.primaryKey,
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
