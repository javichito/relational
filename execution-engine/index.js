import evaluateExpression from './evaluateExpression.js';
import { PlanExecutor } from './PlanExecutor.js';
import ValidationError from './errors/ValidationError.js';
import DivisionByZeroError from './errors/DivisionByZeroError.js';
import {
    toStorageRow, encodePrimaryKey,
    validateAndCastValue
} from './ValueUtils.js';
import {
    reservoirSample, buildEquiDepthHistogram, truncateBoundary, compareValues,
    MAX_SAMPLE_SIZE, DEFAULT_NUM_BUCKETS
} from '../catalog/Statistics.js';


import { LSMTree } from '../storage/lsm/LSMTree.js';
import { Catalog } from '../catalog/Catalog.js';
import { SystemTables } from '../catalog/SystemTables.js';
import { IndexManager } from '../storage/lsm/IndexManager.js';
import { UnifiedWal } from '../storage/lsm/UnifiedWal.js';
import { buildRowKey, buildRowScanRange } from '../storage/lsm/keyUtils.js';
import { migrateLegacyRowKeys } from '../storage/lsm/keyMigration.js';
import { randomUUID } from 'crypto';




export { ValidationError, DivisionByZeroError };

import path from 'path';
import { fileURLToPath } from 'url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const absoluteDataPath = process.env.DATA_DIR || path.join(__dirname, '..', 'data');

// Initialize LSM Tree
const lsm = new LSMTree(absoluteDataPath);
await lsm.open();

// Initialize Catalog (replaces the old tables Map)
const catalog = new Catalog(absoluteDataPath);
await catalog.open();

// One-time idempotent migration of legacy un-namespaced row keys
await migrateLegacyRowKeys(lsm, catalog);

// Backward-compatible view for code that uses tables.get()/has()
const tables = catalog.getTablesView();

// Initialize UnifiedWal for atomic multi-LSM writes (primary + indexes)
const unifiedWal = new UnifiedWal(absoluteDataPath);
unifiedWal.register('primary', lsm);

// Initialize IndexManager and register all index LSMs with UnifiedWal
const indexManager = new IndexManager(absoluteDataPath);
await indexManager.init(catalog.tables);
for (const index of indexManager.getAllIndexes()) {
    const idxSchema = index.indexDef.schema ?? 'public';
    unifiedWal.register(`idx:${idxSchema}.${index.indexDef.name}`, index.lsm);
}

// Startup recovery: clean up incomplete DDL operations
for (const pending of catalog.getPendingOps()) {
    if (pending.type === 'CREATE') {
        // Incomplete create: delete orphaned index files, clear pending
        const idxSchema = pending.indexDef?.schema ?? 'public';
        // eslint-disable-next-line no-await-in-loop
        await indexManager.cleanupOrphanedIndex(pending.name, idxSchema);
        // eslint-disable-next-line no-await-in-loop
        await catalog.dropIndex(pending.name, true);
    } else if (pending.type === 'DROP') {
        // Incomplete drop: finish deletion
        const existingIdx = catalog.getIndex(pending.name);
        const idxSchema = existingIdx?.schema ?? 'public';
        unifiedWal.unregister(`idx:${idxSchema}.${pending.name}`);
        // eslint-disable-next-line no-await-in-loop
        await indexManager.dropIndex(pending.name, true, idxSchema);
        // eslint-disable-next-line no-await-in-loop
        await catalog.dropIndex(pending.name, true);
    }
}

await unifiedWal.open();

import Mutex from '../utils/Mutex.js';
import { Binder } from '../query-processor/binder/Binder.js';

const commitMutex = new Mutex();
const binder = new Binder(catalog);
const planExecutor = new PlanExecutor(catalog, tables, lsm, indexManager, unifiedWal, commitMutex);

export default async (ast, session = null) => {
    // Phase 1: Semantic Analysis (Binding)
    let boundNode;
    try {
        boundNode = binder.bind(ast);
    } catch (err) {
        if (err instanceof ValidationError) throw err;
        throw err;
    }

    if (session && session.transaction && ['CREATE_TABLE_EXPRESSION', 'DROP_TABLE_EXPRESSION', 'CHECKPOINT_STATEMENT'].includes(ast.type)) {
        throw new ValidationError(`Cannot execute ${ast.type} inside a transaction`);
    }

    if (ast.type === 'BEGIN_TRANSACTION') {
        if (session && session.transaction) {
            throw new ValidationError('Transaction already in progress');
        }
        if (session) {
            session.transaction = { writes: [], pkSets: new Map() };
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'COMMIT_TRANSACTION') {
        if (!session || !session.transaction) {
            throw new ValidationError('No active transaction');
        }

        return await commitMutex.runExclusive(async () => {
            const primaryEntries = [];
            // Grouped index entries: Map<indexName, entries[]>
            const allIndexEntries = new Map();

            for (const write of session.transaction.writes) {
                if (write.type === 'INSERT') {
                    const table = tables.get(write.tableName);
                    const schemaName = table?.schema ?? 'public';
                    const pkColName = table?.primaryKey;
                    const pkColIndex = pkColName ? table.columns.findIndex(c => c.name === pkColName) : -1;

                    for (const row of write.rows) {
                        let key;
                        let encodedPk;
                        if (pkColIndex >= 0) {
                            const pkValue = row[pkColIndex];
                            if (pkValue === null || pkValue === undefined) {
                                session.transaction = null;
                                throw new ValidationError(`NULL value not allowed for primary key column ${pkColName}`);
                            }
                            const pkDataType = table.columns[pkColIndex].dataType;
                            encodedPk = encodePrimaryKey(pkValue, pkDataType);
                            key = buildRowKey(write.tableName, encodedPk, schemaName);
                            // Check for duplicate PK at commit time
                            // eslint-disable-next-line no-await-in-loop
                            const existing = await lsm.get(key);
                            if (existing !== null) {
                                session.transaction = null;
                                throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                            }
                        } else {
                            encodedPk = randomUUID();
                            key = buildRowKey(write.tableName, encodedPk, schemaName);
                        }

                        // Check UNIQUE constraints on secondary indexes
                        // eslint-disable-next-line no-await-in-loop
                        const uniqueViolation = await indexManager.checkUniqueConstraints(row, table, write.tableName);
                        if (uniqueViolation.violated) {
                            session.transaction = null;
                            throw new ValidationError(`Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`);
                        }

                        primaryEntries.push({ type: 'put', key, value: toStorageRow(row) });

                        // Build index entries for this row
                        const rowIndexEntries = indexManager.buildInsertEntriesGrouped(row, encodedPk, table, write.tableName);
                        for (const [indexName, entries] of rowIndexEntries) {
                            if (!allIndexEntries.has(indexName)) {
                                allIndexEntries.set(indexName, []);
                            }
                            allIndexEntries.get(indexName).push(...entries);
                        }
                    }
                } else if (write.type === 'UPDATE') {
                    const table = tables.get(write.tableName);
                    const pkColName = table?.primaryKey;
                    const pkColIndex = pkColName ? table.columns.findIndex(c => c.name === pkColName) : -1;

                    for (const update of write.updates) {
                        // OCC Validation
                        // eslint-disable-next-line no-await-in-loop
                        const currentVal = await lsm.get(update.key);
                        if (JSON.stringify(currentVal) !== JSON.stringify(toStorageRow(update.oldRow))) {
                            session.transaction = null;
                            throw new ValidationError('Serialization Error: Concurrent update detected');
                        }

                        // Extract old encodedPK from key
                        const oldEncodedPk = update.key.split(':').slice(2).join(':');
                        let newEncodedPk = oldEncodedPk;
                        let newKey = update.key;

                        // Handle PK updates with DELETE + INSERT
                        if (update.pkWasUpdated && pkColIndex >= 0) {
                            const newPkValue = update.newRow[pkColIndex];
                            if (newPkValue === null || newPkValue === undefined) {
                                session.transaction = null;
                                throw new ValidationError(`NULL value not allowed for primary key column ${pkColName}`);
                            }
                            const pkDataType = table.columns[pkColIndex].dataType;
                            newEncodedPk = encodePrimaryKey(newPkValue, pkDataType);
                            newKey = buildRowKey(write.tableName, newEncodedPk, table?.schema ?? 'public');

                            if (newKey !== update.key) {
                                // eslint-disable-next-line no-await-in-loop
                                const existing = await lsm.get(newKey);
                                if (existing !== null) {
                                    session.transaction = null;
                                    throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                                }
                                primaryEntries.push({ type: 'del', key: update.key });
                                primaryEntries.push({ type: 'put', key: newKey, value: toStorageRow(update.newRow) });
                            } else {
                                primaryEntries.push({ type: 'put', key: update.key, value: toStorageRow(update.newRow) });
                            }
                        } else {
                            primaryEntries.push({ type: 'put', key: update.key, value: toStorageRow(update.newRow) });
                        }

                        // Check UNIQUE constraints for the new row values
                        // eslint-disable-next-line no-await-in-loop
                        const uniqueViolation = await indexManager.checkUniqueConstraints(update.newRow, table, write.tableName, oldEncodedPk);
                        if (uniqueViolation.violated) {
                            session.transaction = null;
                            throw new ValidationError(`Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`);
                        }

                        // Build index update entries (delete old + insert new)
                        const rowIndexEntries = indexManager.buildUpdateEntriesGrouped(update.oldRow, update.newRow, oldEncodedPk, newEncodedPk, table, write.tableName);
                        for (const [indexName, entries] of rowIndexEntries) {
                            if (!allIndexEntries.has(indexName)) {
                                allIndexEntries.set(indexName, []);
                            }
                            allIndexEntries.get(indexName).push(...entries);
                        }
                    }
                } else if (write.type === 'DELETE') {
                    const table = tables.get(write.tableName);

                    for (const del of write.deletes) {
                        // OCC Validation: ensure row hasn't changed since we read it
                        // eslint-disable-next-line no-await-in-loop
                        const currentVal = await lsm.get(del.key);
                        if (JSON.stringify(currentVal) !== JSON.stringify(toStorageRow(del.oldRow))) {
                            session.transaction = null;
                            throw new ValidationError('Serialization Error: Concurrent modification detected');
                        }

                        // Extract encodedPK from key
                        const encodedPk = del.key.split(':').slice(2).join(':');

                        primaryEntries.push({ type: 'del', key: del.key });

                        // Build index delete entries
                        const rowIndexEntries = indexManager.buildDeleteEntriesGrouped(del.oldRow, encodedPk, table, write.tableName);
                        for (const [indexName, entries] of rowIndexEntries) {
                            if (!allIndexEntries.has(indexName)) {
                                allIndexEntries.set(indexName, []);
                            }
                            allIndexEntries.get(indexName).push(...entries);
                        }
                    }
                }
            }

            // Atomic write: primary table + all indexes
            if (primaryEntries.length > 0 || allIndexEntries.size > 0) {
                const lsmBatches = new Map();
                if (primaryEntries.length > 0) {
                    lsmBatches.set('primary', primaryEntries);
                }
                for (const [indexName, entries] of allIndexEntries) {
                    lsmBatches.set(indexName, entries);
                }
                await unifiedWal.multiLSMBatch(lsmBatches);
            }

            // Update stats after the write is durable — counts changes per table
            const statDeltas = new Map();
            for (const write of session.transaction.writes) {
                if (write.type === 'INSERT') {
                    statDeltas.set(write.tableName, (statDeltas.get(write.tableName) ?? 0) + write.rows.length);
                } else if (write.type === 'DELETE') {
                    statDeltas.set(write.tableName, (statDeltas.get(write.tableName) ?? 0) - write.deletes.length);
                }
            }
            for (const [tableName, delta] of statDeltas) {
                catalog.updateStats(tableName, delta);
            }

            session.transaction = null;
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'ROLLBACK_TRANSACTION') {
        if (!session || !session.transaction) {
            throw new ValidationError('No active transaction');
        }
        session.transaction = null;
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'CHECKPOINT_STATEMENT') {
        await catalog.flushStats();
        await lsm.checkpoint();
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'CREATE_TABLE_EXPRESSION') {
        if (catalog.hasTable(ast.tableName)) {
            throw new ValidationError(`Table ${ast.tableName} already exists`);
        }
        const columns = ast.expressions.filter(exp => exp.type === 'COLUMN_DEFINITION');
        await catalog.createTable(ast.tableName, columns);
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'DROP_TABLE_EXPRESSION') {
        const ifExists = ast.expressions.some(e => e.type === 'IF_DEFINITION');
        if (catalog.hasTable(ast.tableName)) {
            const table = catalog.getTable(ast.tableName);
            const schemaName = table?.schema ?? 'public';

            // Drop from catalog first for crash safety: orphaned LSM data is
            // preferable to ghost tables (table exists but data is missing)
            await catalog.dropTable(ast.tableName);

            // Then clean up row data from LSM
            let deleteBatch = [];
            const BATCH_SIZE = 1000;
            const { startKey, endKey } = buildRowScanRange(ast.tableName, schemaName);
            for await (const entry of lsm.scan(startKey, endKey)) {
                deleteBatch.push({ type: 'del', key: entry.key });
                if (deleteBatch.length >= BATCH_SIZE) {
                    await lsm.batch(deleteBatch);
                    deleteBatch = [];
                }
            }
            if (deleteBatch.length > 0) await lsm.batch(deleteBatch);
        } else if (!ifExists) {
            throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'INSERT_INTO_EXPRESSION' || (boundNode && boundNode.type === 'BoundInsert')) {
        const target = (boundNode && boundNode.type === 'BoundInsert') ? boundNode : ast;
        const tableName = target.table || target.tableName;

        if (tables.has(tableName)) {
            const table = tables.get(tableName);

            let rows;
            if (boundNode && boundNode.type === 'BoundInsert') {
                rows = boundNode.values.map(row =>
                    row.map(expr => evaluateExpression(tables, expr, [], [], []))
                );
            } else {
                rows = ast.expressions
                    .filter(exp => exp.type === 'ROW_DEFINITION')
                    .map(exp => exp.expressions.map(columnExpression => evaluateExpression(tables, columnExpression, [], [], [])));
            }

            rows.forEach(row => {
                if (row.length > table.columns.length) {
                    throw new ValidationError(`Number of values is bigger than the number of columns in the table ${ast.tableName}`);
                }

                for (let i = 0; i < row.length; i++) {
                    const colDef = table.columns[i];

                    try {
                        row[i] = validateAndCastValue(row[i], colDef);
                    } catch (err) {
                        throw new ValidationError(err.message);
                    }
                }

                // Validate that all NOT NULL columns have values (PostgreSQL behavior)
                for (let i = row.length; i < table.columns.length; i++) {
                    const colDef = table.columns[i];
                    if (colDef.notNull) {
                        throw new ValidationError(`Missing value for NOT NULL column ${colDef.name}`);
                    }
                }
            });

            if (session && session.transaction) {
                // Immediate PK validation within transaction to catch duplicates early
                const pkColName = table.primaryKey;
                const pkColIndex = pkColName ? table.columns.findIndex(c => c.name === pkColName) : -1;

                try {
                    if (pkColIndex >= 0) {
                        const pkDataType = table.columns[pkColIndex].dataType;
                        // Get or create transaction-local Set for this table
                        if (!session.transaction.pkSets.has(tableName)) {
                            session.transaction.pkSets.set(tableName, new Set());
                        }
                        const txnPkSet = session.transaction.pkSets.get(tableName);

                        for (const row of rows) {
                            const pkValue = row[pkColIndex];
                            if (pkValue === null || pkValue === undefined) {
                                throw new ValidationError(`NULL value not allowed for primary key column ${pkColName}`);
                            }
                            const encodedPk = encodePrimaryKey(pkValue, pkDataType);
                            const storageKey = buildRowKey(ast.tableName, encodedPk, table?.schema ?? 'public');

                            // Check transaction-local Set first (catches duplicates within same txn)
                            if (txnPkSet.has(encodedPk)) {
                                throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                            }
                            // Then check database (catches conflicts with existing data)
                            // eslint-disable-next-line no-await-in-loop
                            const existing = await lsm.get(storageKey);
                            if (existing !== null) {
                                throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                            }
                            // Track this PK in the transaction-local Set
                            txnPkSet.add(encodedPk);
                        }
                    }

                    session.transaction.writes.push({
                        type: 'INSERT',
                        tableName: ast.tableName,
                        rows: rows
                    });
                } catch (e) {
                    // Constraint violation aborts the transaction (PostgreSQL behavior)
                    session.transaction = null;
                    throw e;
                }
            } else {
                // Auto-commit mode: use mutex for atomic PK check + insert
                await commitMutex.runExclusive(async () => {
                    const pkColName = table.primaryKey;
                    const pkColIndex = pkColName ? table.columns.findIndex(c => c.name === pkColName) : -1;
                    // Track PKs within this batch to catch duplicates in multi-row INSERT
                    const batchPkSet = pkColIndex >= 0 ? new Set() : null;

                    const primaryEntries = [];
                    // Grouped index entries: Map<indexName, entries[]>
                    const allIndexEntries = new Map();

                    for (const row of rows) {
                        let key;
                        let encodedPk;
                        if (pkColIndex >= 0) {
                            const pkValue = row[pkColIndex];
                            if (pkValue === null || pkValue === undefined) {
                                throw new ValidationError(`NULL value not allowed for primary key column ${pkColName}`);
                            }
                            // Type-specific encoding for storage efficiency
                            const pkDataType = table.columns[pkColIndex].dataType;
                            encodedPk = encodePrimaryKey(pkValue, pkDataType);
                            key = buildRowKey(ast.tableName, encodedPk, table?.schema ?? 'public');

                            // Check batch-local Set first (catches duplicates within same INSERT)
                            if (batchPkSet.has(encodedPk)) {
                                throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                            }
                            // Then check database
                            // eslint-disable-next-line no-await-in-loop
                            const existing = await lsm.get(key);
                            if (existing !== null) {
                                throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                            }
                            batchPkSet.add(encodedPk);
                        } else {
                            encodedPk = randomUUID();
                            key = buildRowKey(ast.tableName, encodedPk, table?.schema ?? 'public');
                        }

                        // Check UNIQUE constraints on secondary indexes
                        // eslint-disable-next-line no-await-in-loop
                        const uniqueViolation = await indexManager.checkUniqueConstraints(row, table, ast.tableName);
                        if (uniqueViolation.violated) {
                            throw new ValidationError(`Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`);
                        }

                        primaryEntries.push({ type: 'put', key, value: toStorageRow(row) });

                        // Build index entries for this row
                        const rowIndexEntries = indexManager.buildInsertEntriesGrouped(row, encodedPk, table, ast.tableName);
                        for (const [indexName, entries] of rowIndexEntries) {
                            if (!allIndexEntries.has(indexName)) {
                                allIndexEntries.set(indexName, []);
                            }
                            allIndexEntries.get(indexName).push(...entries);
                        }
                    }

                    // Atomic write: primary table + all indexes
                    const lsmBatches = new Map();
                    lsmBatches.set('primary', primaryEntries);
                    for (const [indexName, entries] of allIndexEntries) {
                        lsmBatches.set(indexName, entries);
                    }
                    await unifiedWal.multiLSMBatch(lsmBatches);
                    catalog.updateStats(ast.tableName, rows.length);
                });
            }
        } else {
            throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'UPDATE_STATEMENT' || (boundNode && boundNode.type === 'BoundUpdate')) {
        const isBoundUpdate = boundNode && boundNode.type === 'BoundUpdate';
        if (isBoundUpdate) {
            return await planExecutor.executeUpdate(boundNode, session);
        }
        throw new ValidationError('UPDATE statement was not bound');
    } else if (ast.type === 'DELETE_STATEMENT' || (boundNode && boundNode.type === 'BoundDelete')) {
        const isBoundDelete = boundNode && boundNode.type === 'BoundDelete';
        if (isBoundDelete) {
            return await planExecutor.executeDelete(boundNode, session);
        }
        throw new ValidationError('DELETE statement was not bound');
    } else if (ast.type === 'CREATE_INDEX_STATEMENT') {
        // Validate table exists
        if (!tables.has(ast.tableName)) {
            throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
        }
        const table = tables.get(ast.tableName);
        const schemaName = table?.schema ?? 'public';

        // Build index definition from AST
        const indexDef = {
            name: ast.indexName,
            tableName: ast.tableName,
            schema: schemaName,
            columns: ast.columns,
            includeColumns: ast.includeColumns || [],
            unique: ast.unique || false
        };

        // Mark pending FIRST for crash recovery
        await catalog.markIndexPending(indexDef.name, 'CREATE', indexDef);

        try {
            // Create index and backfill from existing data
            const index = await indexManager.createIndex(indexDef, table, lsm);

            // Register with UnifiedWal for atomic writes
            unifiedWal.register(`idx:${schemaName}.${indexDef.name}`, index.lsm);

            // Persist to catalog (clears pending)
            await catalog.createIndex(indexDef);
        } catch (err) {
            // Cleanup orphaned index files and catalog pending marker
            await indexManager.cleanupOrphanedIndex(indexDef.name, schemaName);
            await catalog.dropIndex(indexDef.name, true);
            throw err;
        }

        return `{"status":"ok"}\0`;
    } else if (ast.type === 'DROP_INDEX_STATEMENT') {
        const ifExists = ast.ifExists || false;
        const indexName = ast.indexName;

        // Check if index exists
        if (!catalog.hasIndex(indexName)) {
            if (!ifExists) {
                throw new ValidationError(`Index ${indexName} doesn't exist`);
            }
            return `{"status":"ok"}\0`;
        }

        const existingIndex = catalog.getIndex(indexName);
        const schemaName = existingIndex?.schema ?? 'public';

        // Mark pending for crash recovery - ensures drop completes on restart
        await catalog.markIndexPending(indexName, 'DROP');

        // Unregister from UnifiedWal first (prevent new writes)
        unifiedWal.unregister(`idx:${schemaName}.${indexName}`);

        // Drop from IndexManager (closes LSM, cleans up files)
        await indexManager.dropIndex(indexName, ifExists, schemaName);

        // Drop from catalog (clears pending)
        await catalog.dropIndex(indexName, ifExists);

        return `{"status":"ok"}\0`;
    } else if (ast.type === 'SHOW_STATEMENT') {
        let result;
        switch (ast.target) {
            case 'TABLES':
                result = SystemTables.getTablesList(catalog);
                break;
            case 'COLUMNS': {
                result = SystemTables.getColumnsList(catalog, ast.tableName);
                if (!result) throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
                break;
            }
            case 'INDEXES': {
                result = SystemTables.getIndexesList(catalog, ast.tableName);
                if (!result) throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
                break;
            }
            case 'CONSTRAINTS': {
                result = SystemTables.getConstraintsList(catalog, ast.tableName);
                if (!result) throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
                break;
            }
            default:
                throw new ValidationError(`Unknown SHOW target: ${ast.target}`);
        }

        const rowsStr = result.rows.map(row =>
            '[' + row.map(v => v === null ? 'null' : JSON.stringify(v)).join(', ') + ']'
        ).join(', ');
        const colNamesStr = result.columnNames.map(n => `"${n}"`).join(', ');
        const colTypesStr = result.columnTypes.map(t => `"${t}"`).join(', ');
        return `{"status":"ok","rows":[${rowsStr}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;

    } else if (ast.type === 'SHOW_TABLE_STATS_STATEMENT') {
        if (!catalog.hasTable(ast.tableName)) {
            throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
        }
        const rowCount = catalog.getRowCount(ast.tableName);
        return `{"status":"ok","rows":[[${rowCount}]],"column_names":["row_count"],"column_types":["INTEGER"]}\0`;

    } else if (ast.type === 'ANALYZE_STATEMENT') {
        if (!catalog.hasTable(ast.tableName)) {
            throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
        }

        const table = tables.get(ast.tableName);
        const indexes = catalog.getIndexesForTable(ast.tableName);

        // Collect the set of columns that have indexes
        const indexedColNames = new Set();
        for (const idx of indexes) {
            for (const col of idx.columns) {
                indexedColNames.add(col);
            }
        }

        // Reservoir sampling: collect at most MAX_SAMPLE_SIZE rows
        const { startKey, endKey } = buildRowScanRange(ast.tableName, table?.schema ?? 'public');
        const scanStream = lsm.scan(startKey, endKey);
        const { sample, totalCount } = await reservoirSample(scanStream, MAX_SAMPLE_SIZE);

        // Reset the in-memory row count to the true count
        const currentCount = catalog.getRowCount(ast.tableName);
        catalog.updateStats(ast.tableName, totalCount - currentCount);

        // Wipe previous column stats so dropped-index columns don't linger
        catalog.stats.clearColumnStats(ast.tableName);

        // Build per-column statistics for each indexed column
        for (const colName of indexedColNames) {
            const colIndex = table.columns.findIndex(c => c.name === colName);
            if (colIndex === -1) continue;

            let nullCount = 0;
            const values = [];

            for (const entry of sample) {
                const row = entry.value;
                const val = row[colIndex];
                if (val === null || val === undefined) {
                    nullCount++;
                } else {
                    values.push(val);
                }
            }

            const sampleSize = sample.length;
            const nullFrac = sampleSize > 0 ? parseFloat((nullCount / sampleSize).toFixed(4)) : 0;

            const distinctSet = new Set(values);
            let nDistinct = distinctSet.size;
            // Scale up distinct count estimate when sampling was used
            if (totalCount > MAX_SAMPLE_SIZE && nDistinct > 0) {
                nDistinct = Math.round(nDistinct * (totalCount / sampleSize));
            }

            values.sort(compareValues);

            const rawBoundaries = buildEquiDepthHistogram(values, DEFAULT_NUM_BUCKETS);
            const histogram = rawBoundaries.map(truncateBoundary);

            catalog.stats.setColumnStats(ast.tableName, colName, {
                nullFrac,
                nDistinct,
                histogram
            });
        }

        return `{"status":"ok"}\0`;

    } else if (ast.type === 'SHOW_COLUMN_STATS_STATEMENT') {
        if (!catalog.hasTable(ast.tableName)) {
            throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
        }
        const colStats = catalog.getColumnStats(ast.tableName);
        const rows = [];
        for (const [colName, stats] of [...colStats].sort((a, b) => a[0].localeCompare(b[0]))) {
            rows.push([
                colName,
                stats.nullFrac,
                stats.nDistinct,
                JSON.stringify(stats.histogram)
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
        const result = SystemTables.describeTable(catalog, ast.tableName);
        if (!result) throw new ValidationError(`Table ${ast.tableName} doesn't exist`);

        const rowsStr = result.rows.map(row =>
            '[' + row.map(v => v === null ? 'null' : JSON.stringify(v)).join(', ') + ']'
        ).join(', ');
        const colNamesStr = result.columnNames.map(n => `"${n}"`).join(', ');
        const colTypesStr = result.columnTypes.map(t => `"${t}"`).join(', ');
        return `{"status":"ok","rows":[${rowsStr}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;

    } else if (ast.type === 'EXPLAIN_STATEMENT' || (boundNode && boundNode.type === 'EXPLAIN_STATEMENT')) {
        const target = (boundNode && boundNode.type === 'EXPLAIN_STATEMENT') ? boundNode : ast;
        const innerBound = target.statement;

        if (!innerBound || !['BoundSelect', 'BoundUpdate', 'BoundDelete'].includes(innerBound.type)) {
            throw new ValidationError('EXPLAIN currently only supports SELECT, UPDATE and DELETE statements');
        }

        if (target.analyze) {
            return await planExecutor.explainAnalyzeStatement(innerBound);
        }
        return planExecutor.explainStatement(innerBound);

    } else if (ast.type === 'SELECT_STATEMENT' || ast.type === 'SET_OPERATION' || (boundNode && (boundNode.type === 'BoundSelect' || boundNode.type === 'BoundSetOperation'))) {
        const isBound = boundNode && (boundNode.type === 'BoundSelect' || boundNode.type === 'BoundSetOperation');
        if (isBound) {
            return await planExecutor.executeSelect(boundNode);
        }
        // Fallback for unbound SELECT (shouldn't happen since Binder handles SELECT_STATEMENT)
        throw new ValidationError('SELECT statement was not bound');
    } else {
        throw new ValidationError(`Unsupported statement type: ${ast.type}`);
    }
}

/**
 * Graceful shutdown: flush all data to SSTables, truncate WAL, close resources.
 * Called by the server's signal handler on SIGTERM/SIGINT.
 */
export async function shutdown() {
    await catalog.flushStats();
    await unifiedWal.close();
    await lsm.close();
}
