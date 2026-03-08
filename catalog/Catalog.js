import { open, mkdir } from 'node:fs/promises';
import path from 'path';
import { TableDescriptor } from './TableDescriptor.js';
import { ColumnDescriptor } from './ColumnDescriptor.js';
import { IndexDescriptor } from './IndexDescriptor.js';
import { Statistics } from './Statistics.js';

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
        this.tables = new Map();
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
            case 'CREATE_TABLE': {
                const columns = edit.columns.map(c => ColumnDescriptor.fromJSON(c));
                const table = new TableDescriptor(edit.name, columns, edit.primaryKey);
                this.tables.set(edit.name, table);
                this.stats.initTable(edit.name);
                break;
            }
            case 'DROP_TABLE': {
                const table = this.tables.get(edit.name);
                if (table) {
                    // Remove all indexes for this table
                    for (const indexName of table.indexes.keys()) {
                        this.indexes.delete(indexName);
                    }
                    this.tables.delete(edit.name);
                }
                this.stats.dropTable(edit.name);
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
                const table = this.tables.get(index.tableName);
                if (table) {
                    table.addIndex(index);
                }
                // Clear any pending op for this index
                this.pendingOps.delete(index.name);
                break;
            }
            case 'DROP_INDEX': {
                const index = this.indexes.get(edit.name);
                if (index) {
                    const table = this.tables.get(index.tableName);
                    if (table) {
                        table.removeIndex(edit.name);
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

    // ==================== Table Operations ====================

    /**
     * Get table by name.
     * @param {string} name - Table name
     * @returns {TableDescriptor|null}
     */
    getTable(name) {
        return this.tables.get(name) ?? null;
    }

    /**
     * Check if table exists.
     * @param {string} name - Table name
     * @returns {boolean}
     */
    hasTable(name) {
        return this.tables.has(name);
    }

    /**
     * Create a new table.
     * @param {string} name - Table name
     * @param {Object[]} columnDefs - Column definitions from AST
     * @returns {Promise<TableDescriptor>}
     */
    async createTable(name, columnDefs) {
        if (this.tables.has(name)) {
            throw new Error(`Table ${name} already exists`);
        }

        const columns = columnDefs.map(c => new ColumnDescriptor(c));
        const pkCol = columns.find(c => c.primaryKey);
        const primaryKey = pkCol?.name ?? null;

        const edit = {
            type: 'CREATE_TABLE',
            name,
            columns: columns.map(c => c.toJSON()),
            primaryKey
        };

        await this._appendEdit(edit);
        this._applyEdit(edit);

        return this.tables.get(name);
    }

    /**
     * Drop a table.
     * @param {string} name - Table name
     * @param {boolean} ifExists - Don't error if table doesn't exist
     */
    async dropTable(name, ifExists = false) {
        if (!this.tables.has(name)) {
            if (ifExists) return;
            throw new Error(`Table ${name} doesn't exist`);
        }

        const edit = { type: 'DROP_TABLE', name };
        await this._appendEdit(edit);
        this._applyEdit(edit);
    }

    /**
     * List all table names.
     * @returns {string[]}
     */
    listTables() {
        return [...this.tables.keys()];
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
        if (!this.tables.has(indexDef.tableName)) {
            throw new Error(`Table ${indexDef.tableName} doesn't exist`);
        }

        const index = new IndexDescriptor(indexDef);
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
     * @param {boolean} ifExists - Don't error if index doesn't exist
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
     * @returns {IndexDescriptor[]}
     */
    getIndexesForTable(tableName) {
        const table = this.tables.get(tableName);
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
     * Get all pending (incomplete) DDL operations.
     * @returns {Array<{name: string, type: 'CREATE'|'DROP', indexDef?: Object}>}
     */
    getPendingOps() {
        return [...this.pendingOps.entries()].map(([name, op]) => ({
            name,
            type: op.type,
            indexDef: op.indexDef
        }));
    }

    // ==================== Introspection ====================

    /**
     * Describe a table (columns, primary key, indexes).
     * @param {string} name - Table name
     * @returns {Object|null}
     */
    describeTable(name) {
        const table = this.tables.get(name);
        if (!table) return null;

        return {
            name: table.name,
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

    /**
     * Get a Map-compatible view for backward compatibility.
     * Execution engine code can use tables.get(name), tables.has(name).
     * Write operations should go through Catalog methods directly.
     * @returns {Map-like object}
     */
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
                return catalog.tables.keys();
            },
            values() {
                return catalog.tables.values();
            },
            entries() {
                return catalog.tables.entries();
            },
            [Symbol.iterator]() {
                return catalog.tables[Symbol.iterator]();
            }
        };
    }
}
