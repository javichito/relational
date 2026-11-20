import evaluateExpression from './evaluateExpression.js';
import { GucRegistry } from './GucRegistry.js';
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

import { SystemTables } from '../catalog/SystemTables.js';
import { buildRowKey, buildRowScanRange } from '../storage/lsm/keyUtils.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../storage/lsm/mvccUtils.js';
import { randomUUID } from 'crypto';
import path from 'path';
import { fileURLToPath } from 'url';
import { Binder } from '../query-processor/binder/Binder.js';
import { DatabaseManager, DEFAULT_DATABASE } from './DatabaseManager.js';

export { ValidationError, DivisionByZeroError };

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const absoluteDataPath = process.env.DATA_DIR || path.join(__dirname, '..', 'data');

const databaseManager = new DatabaseManager(absoluteDataPath);
await databaseManager.open();

/**
 * Return the cluster DatabaseManager instance.
 * @returns {DatabaseManager}
 */
export function getDatabaseManager() {
    return databaseManager;
}

/**
 * Read-only catalog view for PgWire introspection (avoids exposing mutable Catalog methods).
 * @param {string} [databaseName=DEFAULT_DATABASE] - Target database name
 * @returns {Object} Read-only catalog introspection interface
 */
export function getCatalogReader(databaseName = DEFAULT_DATABASE) {
    const db = databaseManager.getDatabase(databaseName) || databaseManager.getDatabase(DEFAULT_DATABASE);
    const catalog = db.catalog;
    return {
        getSchema: (name) => catalog.getSchema(name),
        getSchemasList: () => catalog.getSchemasList(),
        listSchemas: () => catalog.listSchemas(),
        listTables: (schemaName) => catalog.listTables(schemaName),
        resolveTable: (schemaName, tableName) => catalog.resolveTable(schemaName, tableName),
        resolveTableBySearchPath: (tableName, searchPath) => catalog.resolveTableBySearchPath(tableName, searchPath),
        getIndexesForTable: (tableName, schemaName) => catalog.getIndexesForTable(tableName, schemaName),
        hasDatabase: (name) => databaseManager.hasDatabase(name),
        listDatabases: () => databaseManager.listDatabases()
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
function resolveTableWithSchema(catalog, schemaName, tableName, searchPath) {
    if (schemaName) {
        const table = catalog.resolveTable(schemaName, tableName);
        return table ? { schema: schemaName, table } : null;
    }
    return catalog.resolveTableBySearchPath(tableName, searchPath);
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
 * Releases any MVCC snapshot pinned by a transaction descriptor (idempotent).
 * @param {Object|null|undefined} tx - Active transaction descriptor
 */
export function releaseTransactionSnapshot(tx) {
    if (tx && tx.snapshot && tx.txManager) {
        tx.txManager.releaseSnapshot(tx.snapshot);
        tx.snapshot = null;
    }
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
        if (tx.preTxGucs && gucs) {
            gucs.restore(tx.preTxGucs);
            session.searchPath = gucs.getSearchPathArray();
        }
    }
    session.transaction = null;
}

/**
 * Aborts any in-progress transaction and releases any pinned MVCC snapshot when a client
 * disconnects, preventing abandoned sessions from pinning compaction GC indefinitely.
 * @param {Object|null} session - Client session state object
 */
export function cleanupSession(session) {
    if (!session) return;
    const gucs = session.gucs instanceof GucRegistry ? session.gucs : null;
    rollbackTransactionState(session, gucs);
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

/**
 * Parses and executes a bound SQL AST against the storage engine and catalog.
 * @param {Object} ast - Parsed SQL AST node
 * @param {Object|null} [session=null] - Session state (transaction, searchPath, gucs)
 * @returns {Promise<string>} Null-terminated JSON response string
 */
export default async (ast, session = null) => {
    const gucs = GucRegistry.ensureSession(session);
    const searchPath = session?.searchPath ?? gucs.getSearchPathArray();
    if (session && !session.currentDatabase) {
        session.currentDatabase = DEFAULT_DATABASE;
    }

    // Once a transaction has failed, PostgreSQL rejects everything except COMMIT/ROLLBACK
    // until the client explicitly ends the transaction block.
    if (session?.transaction?.failed) {
        if (ast.type === 'ROLLBACK_TRANSACTION') {
            rollbackTransactionState(session, gucs);
            return `{"status":"ok"}\0`;
        }
        if (ast.type === 'COMMIT_TRANSACTION') {
            rollbackTransactionState(session, gucs);
            return `{"status":"ok","command":"ROLLBACK"}\0`;
        }
        const abortedErr = new ValidationError(
            'current transaction is aborted, commands ignored until end of transaction block'
        );
        abortedErr.sqlState = '25P02';
        throw abortedErr;
    }

    try {
        return await executeStatement(ast, session, gucs, searchPath);
    } catch (err) {
        if (session?.transaction && ast.type !== 'COMMIT_TRANSACTION' && ast.type !== 'ROLLBACK_TRANSACTION') {
            if (session.trackFailedTransaction) {
                // Aborted transactions cannot run further reads, so unpin GC snapshot immediately
                releaseTransactionSnapshot(session.transaction);
                session.transaction.failed = true;
            } else {
                // Legacy TCP JSON clients do not send ROLLBACK after an error, so auto-abort immediately
                rollbackTransactionState(session, gucs);
            }
        }
        throw err;
    }
};

async function executeStatement(ast, session, gucs, searchPath) {
    if (session && session.transaction && [
        'CREATE_DATABASE_STATEMENT',
        'DROP_DATABASE_STATEMENT',
        'USE_DATABASE_STATEMENT',
        'CREATE_SCHEMA_STATEMENT',
        'DROP_SCHEMA_STATEMENT',
        'CREATE_TABLE_EXPRESSION',
        'DROP_TABLE_EXPRESSION',
        'CREATE_INDEX_STATEMENT',
        'DROP_INDEX_STATEMENT',
        'CHECKPOINT_STATEMENT'
    ].includes(ast.type)) {
        const err = new ValidationError(`Cannot execute ${ast.type} inside a transaction`);
        err.sqlState = '25001';
        throw err;
    }

    if (ast.type === 'CREATE_DATABASE_STATEMENT') {
        await databaseManager.createDatabase(ast.databaseName, ast.ifNotExists);
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'DROP_DATABASE_STATEMENT') {
        const currentDbName = session?.currentDatabase || DEFAULT_DATABASE;
        await databaseManager.dropDatabase(ast.databaseName, ast.ifExists, currentDbName);
        return `{"status":"ok"}\0`;
    }
    if (ast.type === 'USE_DATABASE_STATEMENT') {
        if (!databaseManager.hasDatabase(ast.databaseName)) {
            const err = new ValidationError(`Database ${ast.databaseName} doesn't exist`);
            err.sqlState = '3D000';
            throw err;
        }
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

    const { catalog, tables, lsm, indexManager, unifiedWal, commitMutex, txManager, planExecutor, deleteLsmKeysByRange } = db;

    // Phase 1: Semantic Analysis (Binding)
    const binder = new Binder(catalog, searchPath);
    const boundNode = binder.bind(ast);

    if (ast.type === 'BEGIN_TRANSACTION') {
        if (session && session.transaction) {
            throw new ValidationError('Transaction already in progress', '25001');
        }
        if (session) {
            const isolationLevel = gucs.get('default_transaction_isolation');
            const tx = txManager.beginTransaction(isolationLevel);
            tx.preTxGucs = gucs.snapshot();
            session.transaction = tx;
            gucs.set('transaction_isolation', isolationLevel);
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'COMMIT_TRANSACTION') {
        if (!session || !session.transaction) {
            throw new ValidationError('No active transaction', '25P01');
        }

        return await commitMutex.runExclusive(async () => {
            const tx = session.transaction;
            try {
                const overlay = tx.writeOverlay;

                if (overlay && overlay.size > 0) {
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

                    // Phase 1: First-committer-wins OCC validation and UNIQUE constraint verification
                    // against latest committed state BEFORE allocating a commitTs or mutating storage.
                    const resolvedTables = new Map();
                    for (const [key, entry] of overlay.entries()) {
                        const qualifiedTable = `${entry.schemaName}.${entry.tableName}`;
                        let table = resolvedTables.get(qualifiedTable);
                        if (!table) {
                            table = catalog.resolveTable(entry.schemaName, entry.tableName);
                            if (!table) {
                                throw new ValidationError(`Table ${entry.tableName} doesn't exist`, '42P01');
                            }
                            resolvedTables.set(qualifiedTable, table);
                        }

                        // eslint-disable-next-line no-await-in-loop
                        const latest = await lsm.getVersionedWithMeta(key, Infinity);

                        if (entry.isNew) {
                            if (latest !== null) {
                                const pkColName = table.primaryKey || 'primary key';
                                throw new ValidationError(
                                    `Duplicate key value violates unique constraint on ${pkColName}`,
                                    '23505'
                                );
                            }
                        } else if (
                            latest === null ||
                            latest.txId !== entry.baseTxId ||
                            (entry.baseTxId === 0 && JSON.stringify(latest.value) !== JSON.stringify(toStorageRow(entry.baseRow)))
                        ) {
                            throw new ValidationError(
                                'Serialization Error: could not serialize access due to concurrent update',
                                '40001'
                            );
                        }

                        if (entry.type === 'put') {
                            const overlayExcludedPKs = tableTouchedPks.get(qualifiedTable) || null;
                            const overlayAddedRows = (tableLiveRows.get(qualifiedTable) || [])
                                .filter(r => r.encodedPk !== entry.encodedPk);
                            // eslint-disable-next-line no-await-in-loop
                            const uniqueViolation = await indexManager.checkUniqueConstraints(
                                entry.row,
                                table,
                                entry.tableName,
                                entry.encodedPk,
                                entry.schemaName,
                                { readTs: Infinity, overlayExcludedPKs, overlayAddedRows }
                            );
                            if (uniqueViolation.violated) {
                                throw new ValidationError(
                                    `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                                    '23505'
                                );
                            }
                        }
                    }

                    // Phase 2: Allocate commitTs, write versioned primary & index entries atomically,
                    // then publish commitTs so readers never see partial writes.
                    const commitTs = await txManager.allocateCommitTs();
                    const primaryDeletes = [];
                    const primaryPuts = [];
                    const indexDeletes = new Map();
                    const indexPuts = new Map();
                    const statDeltas = new Map();

                    const pushGrouped = (groupedMap) => {
                        for (const [indexName, entries] of groupedMap) {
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
                        const table = resolvedTables.get(qualifiedTable);
                        const versionedKey = encodeVersionedKey(key, commitTs);

                        if (entry.type === 'put') {
                            primaryPuts.push({ type: 'put', key: versionedKey, value: toStorageRow(entry.row) });
                            if (entry.isNew) {
                                statDeltas.set(qualifiedTable, (statDeltas.get(qualifiedTable) ?? 0) + 1);
                                pushGrouped(indexManager.buildInsertEntriesGrouped(
                                    entry.row, entry.encodedPk, table, entry.tableName, entry.schemaName, commitTs
                                ));
                            } else {
                                pushGrouped(indexManager.buildUpdateEntriesGrouped(
                                    entry.baseRow, entry.row, entry.encodedPk, entry.encodedPk,
                                    table, entry.tableName, entry.schemaName, commitTs
                                ));
                            }
                        } else {
                            primaryDeletes.push({ type: 'put', key: versionedKey, value: MVCC_TOMBSTONE });
                            statDeltas.set(qualifiedTable, (statDeltas.get(qualifiedTable) ?? 0) - 1);
                            pushGrouped(indexManager.buildDeleteEntriesGrouped(
                                entry.baseRow, entry.encodedPk, table, entry.tableName, entry.schemaName, commitTs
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

                    if (lsmBatches.size > 0) {
                        await unifiedWal.multiLSMBatch(lsmBatches);
                    }
                    txManager.publishCommitTs(commitTs);

                    for (const [qualifiedName, delta] of statDeltas) {
                        if (delta !== 0) {
                            catalog.updateStats(qualifiedName, delta);
                        }
                    }
                }

                releaseTransactionSnapshot(tx);
                if (tx.localGucs) {
                    for (const [k, prevVal] of tx.localGucs.entries()) {
                        gucs.values.set(k, prevVal);
                    }
                }
                gucs.set('transaction_isolation', gucs.get('default_transaction_isolation'));
                session.searchPath = gucs.getSearchPathArray();
                session.transaction = null;
                return `{"status":"ok"}\0`;
            } catch (err) {
                // COMMIT terminates the transaction block even when commit-time validation fails
                rollbackTransactionState(session, gucs);
                throw err;
            }
        });
    } else if (ast.type === 'ROLLBACK_TRANSACTION') {
        if (!session || !session.transaction) {
            throw new ValidationError('No active transaction', '25P01');
        }
        rollbackTransactionState(session, gucs);
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'CHECKPOINT_STATEMENT') {
        await catalog.flushStats();
        await lsm.checkpoint();
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'CREATE_SCHEMA_STATEMENT') {
        if (ast.schemaName.startsWith('rel_')) {
            throw new ValidationError(`Schema name cannot start with reserved prefix 'rel_'`, '42939');
        }
        return await commitMutex.runExclusive(async () => {
            if (catalog.getSchema(ast.schemaName)) {
                if (ast.ifNotExists) {
                    return `{"status":"ok"}\0`;
                }
                throw new ValidationError(`Schema ${ast.schemaName} already exists`, '42P06');
            }
            await catalog.createSchema(ast.schemaName);
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'DROP_SCHEMA_STATEMENT') {
        if (ast.schemaName.startsWith('rel_') || ast.schemaName === 'pg_catalog' || ast.schemaName === 'information_schema') {
            throw new ValidationError(`Cannot drop system schema ${ast.schemaName}`, '42501');
        }
        return await commitMutex.runExclusive(async () => {
            const schema = catalog.getSchema(ast.schemaName);
            if (!schema) {
                if (ast.ifExists) {
                    return `{"status":"ok"}\0`;
                }
                throw new ValidationError(`Schema ${ast.schemaName} doesn't exist`, '3F000');
            }
            if (schema.tables.size > 0 && !ast.cascade) {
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
    } else if (ast.type === 'CREATE_TABLE_EXPRESSION') {
        return await commitMutex.runExclusive(async () => {
            let targetSchema = ast.schemaName;
            if (!targetSchema) {
                targetSchema = searchPath.find(s => !s.startsWith('rel_') && s !== 'pg_catalog' && s !== 'information_schema' && catalog.getSchema(s));
                if (!targetSchema) {
                    throw new ValidationError('No schema has been selected to create in', '3F000');
                }
            }
            assertWritableSchema(targetSchema);
            if (!catalog.getSchema(targetSchema)) {
                throw new ValidationError(`Schema ${targetSchema} doesn't exist`, '3F000');
            }
            if (catalog.resolveTable(targetSchema, ast.tableName)) {
                throw new ValidationError(`Table ${ast.tableName} already exists`, '42P07');
            }
            const columns = ast.expressions.filter(exp => exp.type === 'COLUMN_DEFINITION');
            await catalog.createTable(targetSchema, ast.tableName, columns);
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'DROP_TABLE_EXPRESSION') {
        const ifExists = ast.expressions.some(e => e.type === 'IF_DEFINITION');
        return await commitMutex.runExclusive(async () => {
            const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
            if (resolved) {
                const { schema: schemaName } = resolved;
                assertWritableSchema(schemaName);
                const tableIndexes = catalog.getIndexesForTable(ast.tableName, schemaName);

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
            } else if (!ifExists) {
                throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
            }
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'INSERT_INTO_EXPRESSION' || (boundNode && boundNode.type === 'BoundInsert')) {
        const target = (boundNode && boundNode.type === 'BoundInsert') ? boundNode : ast;
        const tableName = target.table || target.tableName;
        let schemaName;
        if (boundNode && boundNode.type === 'BoundInsert') {
            schemaName = boundNode.schema;
        } else {
            const resolved = resolveTableWithSchema(catalog, ast.schemaName, tableName, searchPath);
            schemaName = resolved ? resolved.schema : (ast.schemaName ?? 'public');
        }
        assertWritableSchema(schemaName);
        const table = catalog.resolveTable(schemaName, tableName);

        if (!table) {
            throw new ValidationError(`Table ${tableName} doesn't exist`, '42P01');
        }

        let rows;
        if (boundNode && boundNode.type === 'BoundInsert') {
            rows = boundNode.values.map(row =>
                row.map(expr => evaluateExpression(tables, expr, [], [], [], null, false, session))
            );
        } else {
            rows = ast.expressions
                .filter(exp => exp.type === 'ROW_DEFINITION')
                .map(exp => exp.expressions.map(columnExpression => evaluateExpression(tables, columnExpression, [], [], [], null, false, session)));
        }

        rows.forEach(row => {
            if (row.length > table.columns.length) {
                throw new ValidationError(`Number of values is bigger than the number of columns in the table ${ast.tableName}`, '42601');
            }

            for (let i = 0; i < row.length; i++) {
                const colDef = table.columns[i];

                try {
                    row[i] = validateAndCastValue(row[i], colDef);
                } catch (err) {
                    throw new ValidationError(err.message, err.sqlState);
                }
            }

            // Validate that all NOT NULL columns have values (PostgreSQL behavior)
            for (let i = row.length; i < table.columns.length; i++) {
                const colDef = table.columns[i];
                if (colDef.notNull) {
                    throw new ValidationError(`Missing value for NOT NULL column ${colDef.name}`, '23502');
                }
            }
        });

        if (session && session.transaction) {
            await withStatementSnapshot(txManager, session, async (readTs) => {
                const pkColName = table.primaryKey;
                const pkColIndex = pkColName ? table.columns.findIndex(c => c.name === pkColName) : -1;
                const stagedOverlay = new Map(session.transaction.writeOverlay);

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

                for (const row of rows) {
                    let encodedPk;
                    let storageKey;
                    if (pkColIndex >= 0) {
                        const pkValue = row[pkColIndex];
                        if (pkValue === null || pkValue === undefined) {
                            throw new ValidationError(`NULL value not allowed for primary key column ${pkColName}`, '23502');
                        }
                        const pkDataType = table.columns[pkColIndex].dataType;
                        encodedPk = encodePrimaryKey(pkValue, pkDataType);
                        storageKey = buildRowKey(tableName, encodedPk, schemaName);

                        const existingOv = stagedOverlay.get(storageKey);
                        if (existingOv && existingOv.type === 'put') {
                            throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`, '23505');
                        }
                        if (!existingOv) {
                            // eslint-disable-next-line no-await-in-loop
                            const existing = await lsm.getVersionedWithMeta(storageKey, readTs);
                            if (existing !== null) {
                                throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`, '23505');
                            }
                        }
                    } else {
                        encodedPk = randomUUID();
                        storageKey = buildRowKey(tableName, encodedPk, schemaName);
                    }

                    const { overlayExcludedPKs, overlayAddedRows } = collectTableOverlayState();
                    // eslint-disable-next-line no-await-in-loop
                    const uniqueViolation = await indexManager.checkUniqueConstraints(
                        row, table, tableName, null, schemaName,
                        { readTs, overlayExcludedPKs, overlayAddedRows }
                    );
                    if (uniqueViolation.violated) {
                        throw new ValidationError(
                            `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                            '23505'
                        );
                    }

                    const prevDel = stagedOverlay.get(storageKey);
                    if (prevDel && prevDel.type === 'del') {
                        // DELETE followed by INSERT on the same PK replaces the original committed row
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
                }

                session.transaction.writeOverlay = stagedOverlay;
            });
        } else {
            // Auto-commit mode: validate PK + UNIQUE, allocate commitTs, write versioned batch, publish
            await commitMutex.runExclusive(async () => {
                const pkColName = table.primaryKey;
                const pkColIndex = pkColName ? table.columns.findIndex(c => c.name === pkColName) : -1;
                const batchPkSet = pkColIndex >= 0 ? new Set() : null;
                const batchAddedRows = [];
                const preparedRows = [];

                for (const row of rows) {
                    let key;
                    let encodedPk;
                    if (pkColIndex >= 0) {
                        const pkValue = row[pkColIndex];
                        if (pkValue === null || pkValue === undefined) {
                            throw new ValidationError(`NULL value not allowed for primary key column ${pkColName}`, '23502');
                        }
                        const pkDataType = table.columns[pkColIndex].dataType;
                        encodedPk = encodePrimaryKey(pkValue, pkDataType);
                        key = buildRowKey(tableName, encodedPk, schemaName);

                        if (batchPkSet.has(encodedPk)) {
                            throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`, '23505');
                        }
                        // eslint-disable-next-line no-await-in-loop
                        const existing = await lsm.getVersionedWithMeta(key, Infinity);
                        if (existing !== null) {
                            throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`, '23505');
                        }
                        batchPkSet.add(encodedPk);
                    } else {
                        encodedPk = randomUUID();
                        key = buildRowKey(tableName, encodedPk, schemaName);
                    }

                    // eslint-disable-next-line no-await-in-loop
                    const uniqueViolation = await indexManager.checkUniqueConstraints(
                        row, table, tableName, null, schemaName,
                        { readTs: Infinity, overlayAddedRows: batchAddedRows }
                    );
                    if (uniqueViolation.violated) {
                        throw new ValidationError(
                            `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                            '23505'
                        );
                    }

                    batchAddedRows.push({ encodedPk, row });
                    preparedRows.push({ key, encodedPk, row });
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
                await unifiedWal.multiLSMBatch(lsmBatches);
                txManager.publishCommitTs(commitTs);
                catalog.updateStats(`${schemaName}.${tableName}`, rows.length);
            });
        }
        const rowCount = rows.length;
        return `{"status":"ok","command":"INSERT 0 ${rowCount}","rowCount":${rowCount}}\0`;
    } else if (ast.type === 'UPDATE_STATEMENT' || (boundNode && boundNode.type === 'BoundUpdate')) {
        const isBoundUpdate = boundNode && boundNode.type === 'BoundUpdate';
        if (isBoundUpdate) {
            assertWritableSchema(boundNode.schema);
            return await withStatementSnapshot(txManager, session, (readTs) =>
                planExecutor.executeUpdate(boundNode, session, readTs)
            );
        }
        throw new ValidationError('UPDATE statement was not bound');
    } else if (ast.type === 'DELETE_STATEMENT' || (boundNode && boundNode.type === 'BoundDelete')) {
        const isBoundDelete = boundNode && boundNode.type === 'BoundDelete';
        if (isBoundDelete) {
            assertWritableSchema(boundNode.schema);
            return await withStatementSnapshot(txManager, session, (readTs) =>
                planExecutor.executeDelete(boundNode, session, readTs)
            );
        }
        throw new ValidationError('DELETE statement was not bound');
    } else if (ast.type === 'CREATE_INDEX_STATEMENT') {
        return await commitMutex.runExclusive(async () => {
            const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
            if (!resolved) {
                throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
            }
            const { schema: schemaName, table } = resolved;
            assertWritableSchema(schemaName);

            if (catalog.hasIndex(ast.indexName, schemaName)) {
                throw new ValidationError(`Index ${ast.indexName} already exists in schema ${schemaName}`, '42P07');
            }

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
            await catalog.markIndexPending(indexDef.name, 'CREATE', indexDef, schemaName);

            try {
                // Backfill live rows at current committed timestamp and write index entries at a new commitTs
                const readTs = txManager.lastCommittedTs;
                const commitTs = await txManager.allocateCommitTs();
                const index = await indexManager.createIndex(indexDef, table, lsm, { readTs, commitTs });

                // Register with UnifiedWal for atomic writes
                unifiedWal.register(`idx:${schemaName}.${indexDef.name}`, index.lsm);

                // Persist to catalog (clears pending) and publish the new commitTs
                await catalog.createIndex(indexDef);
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
    } else if (ast.type === 'DROP_INDEX_STATEMENT') {
        const ifExists = ast.ifExists || false;
        const indexName = ast.indexName;
        const explicitSchema = ast.schemaName || null;

        return await commitMutex.runExclusive(async () => {
            if (explicitSchema) {
                assertWritableSchema(explicitSchema);
            }

            let schemaName;
            let existingIndex;
            if (explicitSchema) {
                schemaName = explicitSchema;
                existingIndex = catalog.resolveIndex(schemaName, indexName);
            } else {
                const resolved = catalog.resolveIndexBySearchPath(indexName, searchPath);
                if (resolved) {
                    schemaName = resolved.schema;
                    existingIndex = resolved.index;
                }
            }

            if (!existingIndex) {
                if (!ifExists) {
                    const displayName = explicitSchema ? `${explicitSchema}.${indexName}` : indexName;
                    throw new ValidationError(`Index ${displayName} doesn't exist`, '42704');
                }
                return `{"status":"ok"}\0`;
            }

            assertWritableSchema(schemaName);

            // Mark pending for crash recovery - ensures drop completes on restart
            await catalog.markIndexPending(indexName, 'DROP', null, schemaName);

            // Unregister from UnifiedWal first (prevent new writes)
            unifiedWal.unregister(`idx:${schemaName}.${indexName}`);

            // Drop from IndexManager (closes LSM, cleans up files)
            await indexManager.dropIndex(indexName, ifExists, schemaName);

            // Drop from catalog (clears pending)
            await catalog.dropIndex(indexName, ifExists, schemaName);

            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'SET_STATEMENT') {
        const paramName = ast.variable.toLowerCase();
        const tx = session?.transaction;
        if (tx && paramName === 'transaction_isolation' && tx.hasExecutedStatement) {
            throw new ValidationError('SET TRANSACTION ISOLATION LEVEL must be called before any query', '25001');
        }
        const prevVal = tx ? (gucs.has(paramName) ? gucs.get(paramName) : undefined) : undefined;
        if (ast.isDefault) {
            gucs.reset(paramName);
        } else {
            const rawValue = paramName === 'search_path' ? ast.schemas : ast.value;
            gucs.set(paramName, rawValue, { catalog });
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
                result = SystemTables.getSchemasList(catalog);
                break;
            case 'GUC': {
                const def = gucs.getDefinition(ast.variable);
                const value = gucs.get(ast.variable);
                result = {
                    rows: [[value]],
                    columnNames: [def.name],
                    columnTypes: ['TEXT']
                };
                break;
            }
            case 'ALL': {
                const all = gucs.getAll();
                result = {
                    rows: all.map(item => [item.name, item.setting, item.description]),
                    columnNames: ['name', 'setting', 'description'],
                    columnTypes: ['TEXT', 'TEXT', 'TEXT']
                };
                break;
            }
            case 'TABLES':
                result = SystemTables.getTablesList(catalog);
                break;
            case 'COLUMNS': {
                const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
                if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                result = SystemTables.getColumnsList(catalog, ast.tableName, resolved.schema);
                break;
            }
            case 'INDEXES': {
                if (ast.tableName) {
                    const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
                    if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                    result = SystemTables.getIndexesList(catalog, ast.tableName, resolved.schema);
                } else {
                    result = SystemTables.getIndexesList(catalog);
                }
                break;
            }
            case 'CONSTRAINTS': {
                if (ast.tableName) {
                    const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
                    if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
                    result = SystemTables.getConstraintsList(catalog, ast.tableName, resolved.schema);
                } else {
                    result = SystemTables.getConstraintsList(catalog);
                }
                break;
            }
            default:
                throw new ValidationError(`Unknown SHOW target: ${ast.target}`, '42601');
        }

        return formatShowResult(result);

    } else if (ast.type === 'SHOW_TABLE_STATS_STATEMENT') {
        const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
        if (!resolved) {
            throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        }
        const rowCount = catalog.getRowCount(`${resolved.schema}.${ast.tableName}`);
        return `{"status":"ok","rows":[[${rowCount}]],"column_names":["row_count"],"column_types":["INTEGER"]}\0`;

    } else if (ast.type === 'ANALYZE_STATEMENT') {
        const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
        if (!resolved) {
            throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        }

        const { schema: schemaName, table } = resolved;
        if (table.isVirtual) {
            throw new ValidationError(`Cannot analyze virtual system table ${schemaName}.${ast.tableName}`, '42501');
        }
        const statsKey = `${schemaName}.${ast.tableName}`;
        const indexes = catalog.getIndexesForTable(ast.tableName, schemaName);

        // Collect the set of columns that have indexes
        const indexedColNames = new Set();
        for (const idx of indexes) {
            for (const col of idx.columns) {
                indexedColNames.add(col);
            }
        }

        // Reservoir sampling over MVCC-visible live rows: collect at most MAX_SAMPLE_SIZE rows
        const { startKey, endKey } = buildRowScanRange(ast.tableName, schemaName);
        const { sample, totalCount } = await withStatementSnapshot(txManager, session, async (readTs) => {
            const scanStream = lsm.scanVersioned(startKey, endKey, readTs);
            return await reservoirSample(scanStream, MAX_SAMPLE_SIZE);
        });

        // Reset the in-memory row count to the true count
        const currentCount = catalog.getRowCount(statsKey);
        catalog.updateStats(statsKey, totalCount - currentCount);

        // Wipe previous column stats so dropped-index columns don't linger
        catalog.stats.clearColumnStats(statsKey);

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

            catalog.stats.setColumnStats(statsKey, colName, {
                nullFrac,
                nDistinct,
                histogram
            });
        }

        return `{"status":"ok"}\0`;

    } else if (ast.type === 'SHOW_COLUMN_STATS_STATEMENT') {
        const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
        if (!resolved) {
            throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        }
        const colStats = catalog.getColumnStats(`${resolved.schema}.${ast.tableName}`);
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
        const resolved = resolveTableWithSchema(catalog, ast.schemaName, ast.tableName, searchPath);
        if (!resolved) throw new ValidationError(`Table ${ast.schemaName ? `${ast.schemaName}.` : ''}${ast.tableName} doesn't exist`, '42P01');
        const result = SystemTables.describeTable(catalog, ast.tableName, resolved.schema);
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

        if (!innerBound || !['BoundSelect', 'BoundUpdate', 'BoundDelete'].includes(innerBound.type)) {
            throw new ValidationError('EXPLAIN currently only supports SELECT, UPDATE and DELETE statements', '0A000');
        }

        if (target.analyze) {
            return await withStatementSnapshot(txManager, session, (readTs) =>
                planExecutor.explainAnalyzeStatement(innerBound, session, readTs)
            );
        }
        return planExecutor.explainStatement(innerBound);

    } else if (ast.type === 'SELECT_STATEMENT' || ast.type === 'SET_OPERATION' || (boundNode && (boundNode.type === 'BoundSelect' || boundNode.type === 'BoundSetOperation'))) {
        const isBound = boundNode && (boundNode.type === 'BoundSelect' || boundNode.type === 'BoundSetOperation');
        if (isBound) {
            return await withStatementSnapshot(txManager, session, (readTs) =>
                planExecutor.executeSelect(boundNode, session, readTs)
            );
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
    await databaseManager.closeAll();
}
