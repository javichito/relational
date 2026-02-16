import { streamFilter, streamTake, streamSkip } from './iteratorUtils.js';
import { MAX_STRING_LENGTH } from "../utils/constants.js";
import validateNoNestedAggregates from "./validateAggregates.js";
import getExpressionDataType from './getExpressionDataType.js';

import processFromClause from './processFromClause.js';
import evaluateExpression from './evaluateExpression.js';
import processGroupBy from './processGroupBy.js';
import isValidGroupByReference from './validateGroupBy.js';
import ValidationError from './errors/ValidationError.js';
import DivisionByZeroError from './errors/DivisionByZeroError.js';
import {
    toStorageRow, fromStorageRow, isNumeric, isInteger, toOutputValue, getValueType,
    compareValues, toFloat, toFloat32, toBigInt,
    isDate, isTime, isTimestamp, isTimestampTZ, isInterval,
    parseDate, parseTime, parseTimestamp, parseTimestampTZ, parseInterval
} from './ValueUtils.js';


import { LSMTree } from '../storage/lsm/LSMTree.js';
import { Catalog } from '../catalog/Catalog.js';
import { SystemTables } from '../catalog/SystemTables.js';
import { IndexManager } from '../storage/lsm/IndexManager.js';
import { UnifiedWal } from '../storage/lsm/UnifiedWal.js';
import { randomUUID } from 'crypto';

// Security: Maximum primary key length (255 bytes like PostgreSQL's practical limit)
const MAX_PK_LENGTH = 255;

/**
 * Encodes a primary key value for safe, order-preserving storage keys.
 *
 * Type-specific encoding for storage efficiency:
 *   - SMALLINT: 'h' + 2-byte big-endian (sign-flipped)
 *   - INTEGER/INT: 'l' + 4-byte big-endian (sign-flipped)
 *   - BIGINT: 'q' + 8-byte big-endian (sign-flipped)
 *   - TEXT/VARCHAR/CHAR: 's' + hex-encoded UTF-8
 *
 * Uses big-endian with sign flip for correct byte-wise ordering of signed integers.
 * This is the production-grade approach used by CockroachDB and FoundationDB.
 *
 * @param {*} value - The PK value (string, number, or BigInt)
 * @param {string} dataType - The column data type from schema
 * @returns {string} - Safe, order-preserving encoded key component
 * @throws {ValidationError} - If PK exceeds length limit
 */
function encodePrimaryKey(value, dataType) {
    switch (dataType) {
        case 'SMALLINT':
            return encodeSmallIntPK(value);
        case 'INTEGER':
        case 'INT':
            return encodeIntPK(value);
        case 'BIGINT':
            return encodeBigIntPK(value);
        default:
            return encodeStringPK(value);
    }
}

/** SMALLINT: 2-byte big-endian with sign flip. Prefix 'h' (half-word). */
function encodeSmallIntPK(value) {
    const buf = Buffer.alloc(2);
    const unsigned = (Number(value) & 0xFFFF) ^ 0x8000;
    buf.writeUInt16BE(unsigned);
    return 'h' + buf.toString('hex');
}

/** INTEGER: 4-byte big-endian with sign flip. Prefix 'l' (long). */
function encodeIntPK(value) {
    const buf = Buffer.alloc(4);
    const unsigned = (Number(value) >>> 0) ^ 0x80000000;
    buf.writeUInt32BE(unsigned >>> 0);
    return 'l' + buf.toString('hex');
}

/** BIGINT: 8-byte big-endian with sign flip. Prefix 'q' (quad-word). */
function encodeBigIntPK(value) {
    const buf = Buffer.alloc(8);
    const bigVal = typeof value === 'bigint' ? value : BigInt(value);
    const unsigned = BigInt.asUintN(64, bigVal) ^ 0x8000000000000000n;
    buf.writeBigUInt64BE(unsigned);
    return 'q' + buf.toString('hex');
}

/** String: hex-encoded UTF-8 with 's' prefix. */
function encodeStringPK(value) {
    const bytes = Buffer.from(String(value), 'utf8');
    if (bytes.length > MAX_PK_LENGTH) {
        throw new ValidationError(`Primary key value exceeds maximum length of ${MAX_PK_LENGTH} bytes`);
    }
    return 's' + bytes.toString('hex');
}

const hasAggregates = (node) => {
    if (!node) return false;
    if (Array.isArray(node)) return node.some(hasAggregates);
    if (node.type === 'FUNCTION_CALL' && ['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(node.functionName)) {
        return true;
    }
    if (node.expression) return hasAggregates(node.expression);
    if (node.expressions) return hasAggregates(node.expressions);
    if (node.left) if (hasAggregates(node.left)) return true;
    if (node.right) if (hasAggregates(node.right)) return true;
    if (node.arguments) return hasAggregates(node.arguments);
    return false;
};

export { ValidationError, DivisionByZeroError };

import path from 'path';
import { fileURLToPath } from 'url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const absoluteDataPath = path.join(__dirname, '..', 'data');

// Initialize LSM Tree
const lsm = new LSMTree(absoluteDataPath);
await lsm.open();

// Initialize Catalog (replaces the old tables Map)
const catalog = new Catalog(absoluteDataPath);
await catalog.open();

// Backward-compatible view for code that uses tables.get()/has()
const tables = catalog.getTablesView();

// Initialize UnifiedWal for atomic multi-LSM writes (primary + indexes)
const unifiedWal = new UnifiedWal(absoluteDataPath);
unifiedWal.register('primary', lsm);

// Initialize IndexManager and register all index LSMs with UnifiedWal
const indexManager = new IndexManager(absoluteDataPath);
await indexManager.init(catalog.tables);
for (const index of indexManager.getAllIndexes()) {
    unifiedWal.register(`idx:${index.indexDef.name}`, index.lsm);
}

// Startup recovery: clean up incomplete DDL operations
for (const pending of catalog.getPendingOps()) {
    if (pending.type === 'CREATE') {
        // Incomplete create: delete orphaned index files, clear pending
        // eslint-disable-next-line no-await-in-loop
        await indexManager.cleanupOrphanedIndex(pending.name);
        // eslint-disable-next-line no-await-in-loop
        await catalog.dropIndex(pending.name, true);
    } else if (pending.type === 'DROP') {
        // Incomplete drop: finish deletion
        unifiedWal.unregister(`idx:${pending.name}`);
        // eslint-disable-next-line no-await-in-loop
        await indexManager.dropIndex(pending.name, true);
        // eslint-disable-next-line no-await-in-loop
        await catalog.dropIndex(pending.name, true);
    }
}

await unifiedWal.open();

import Mutex from '../utils/Mutex.js';
import { Binder } from './binder/Binder.js';

const commitMutex = new Mutex();
const binder = new Binder(catalog);

export default async (ast, session = null) => {
    // Phase 1: Semantic Analysis (Binding)
    // We bind the AST to validate it against the catalog (types, existence).
    // For now, we discard the bound plan and proceed with the existing execution engine,
    // which effectively uses the Binder as a validator.
    if (binder.bind(ast)) {
        // Binding successful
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
                            key = `row:${write.tableName}:${encodedPk}`;
                            // Check for duplicate PK at commit time
                            // eslint-disable-next-line no-await-in-loop
                            const existing = await lsm.get(key);
                            if (existing !== null) {
                                session.transaction = null;
                                throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                            }
                        } else {
                            encodedPk = randomUUID();
                            key = `row:${write.tableName}:${encodedPk}`;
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
                            const newPkValue = update.row[pkColIndex];
                            if (newPkValue === null || newPkValue === undefined) {
                                session.transaction = null;
                                throw new ValidationError(`NULL value not allowed for primary key column ${pkColName}`);
                            }
                            const pkDataType = table.columns[pkColIndex].dataType;
                            newEncodedPk = encodePrimaryKey(newPkValue, pkDataType);
                            newKey = `row:${write.tableName}:${newEncodedPk}`;

                            if (newKey !== update.key) {
                                // eslint-disable-next-line no-await-in-loop
                                const existing = await lsm.get(newKey);
                                if (existing !== null) {
                                    session.transaction = null;
                                    throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                                }
                                primaryEntries.push({ type: 'del', key: update.key });
                                primaryEntries.push({ type: 'put', key: newKey, value: toStorageRow(update.row) });
                            } else {
                                primaryEntries.push({ type: 'put', key: update.key, value: toStorageRow(update.row) });
                            }
                        } else {
                            primaryEntries.push({ type: 'put', key: update.key, value: toStorageRow(update.row) });
                        }

                        // Check UNIQUE constraints for the new row values
                        // eslint-disable-next-line no-await-in-loop
                        const uniqueViolation = await indexManager.checkUniqueConstraints(update.row, table, write.tableName, oldEncodedPk);
                        if (uniqueViolation.violated) {
                            session.transaction = null;
                            throw new ValidationError(`Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`);
                        }

                        // Build index update entries (delete old + insert new)
                        const rowIndexEntries = indexManager.buildUpdateEntriesGrouped(update.oldRow, update.row, oldEncodedPk, newEncodedPk, table, write.tableName);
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
            // Drop from catalog first for crash safety: orphaned LSM data is
            // preferable to ghost tables (table exists but data is missing)
            await catalog.dropTable(ast.tableName);

            // Then clean up row data from LSM
            let deleteBatch = [];
            const BATCH_SIZE = 1000;
            for await (const entry of lsm.scan(`row:${ast.tableName}:`, `row:${ast.tableName}:~`)) {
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
    } else if (ast.type === 'INSERT_INTO_EXPRESSION') {
        if (tables.has(ast.tableName)) {
            const table = tables.get(ast.tableName);

            const rows = ast.expressions
                .filter(exp => exp.type === 'ROW_DEFINITION')
                .map(exp => exp.expressions.map(columnExpression => evaluateExpression(tables, columnExpression, [], [], [])));

            rows.forEach(row => {
                if (row.length > table.columns.length) {
                    throw new ValidationError(`Number of values is bigger than the number of columns in the table ${ast.tableName}`);
                }

                for (let i = 0; i < row.length; i++) {
                    const colDef = table.columns[i];
                    const columnType = colDef.dataType;
                    const value = row[i];
                    const valueType = getValueType(value);

                    // NOT NULL constraint check
                    if (colDef.notNull && (value === null || value === undefined)) {
                        throw new ValidationError(`NULL value not allowed for column ${colDef.name}`);
                    }

                    // Integer types with range validation
                    if (columnType === 'INTEGER' || columnType === 'INT') {
                        if (valueType !== 'INTEGER' && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into INTEGER column ${table.columns[i].name}`);
                        }
                        if (valueType === 'INTEGER' && (value < -2147483648 || value > 2147483647)) {
                            throw new ValidationError(`Value ${value} is out of range for INTEGER (-2147483648 to 2147483647)`);
                        }
                    } else if (columnType === 'SMALLINT') {
                        if (valueType !== 'INTEGER' && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into SMALLINT column ${table.columns[i].name}`);
                        }
                        if (valueType === 'INTEGER' && (value < -32768 || value > 32767)) {
                            throw new ValidationError(`Value ${value} is out of range for SMALLINT (-32768 to 32767)`);
                        }
                    } else if (columnType === 'BIGINT') {
                        // BIGINT accepts both INTEGER and BIGINT values
                        if (!isInteger(value) && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into BIGINT column ${table.columns[i].name}`);
                        }
                        // Coerce to BigInt for proper 8-byte integer storage
                        if (valueType !== 'NULL') {
                            const bigVal = toBigInt(value);
                            if (bigVal < -9223372036854775808n || bigVal > 9223372036854775807n) {
                                throw new ValidationError(`Value ${value} is out of range for BIGINT`);
                            }
                            row[i] = bigVal;
                        }
                    } else if (columnType === 'BOOLEAN') {
                        if (valueType !== 'BOOLEAN' && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into BOOLEAN column ${table.columns[i].name}`);
                        }
                    } else if (columnType === 'TEXT') {
                        if (valueType !== 'STRING' && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into TEXT column ${table.columns[i].name}`);
                        }
                        // 16KB size limit to protect LSM storage from pathologically large values
                        if (valueType === 'STRING' && Buffer.byteLength(value, 'utf8') > MAX_STRING_LENGTH) {
                            throw new ValidationError(`String value exceeds maximum size of 16KB`);
                        }
                    } else if (columnType === 'VARCHAR') {
                        if (valueType !== 'STRING' && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into VARCHAR column ${table.columns[i].name}`);
                        }
                        if (valueType === 'STRING') {
                            // Enforce 16KB limit regardless of declared length
                            if (Buffer.byteLength(value, 'utf8') > MAX_STRING_LENGTH) {
                                throw new ValidationError(`String value exceeds maximum size of 16KB`);
                            }
                            const maxLen = table.columns[i].maxLength;
                            if (maxLen && value.length > maxLen) {
                                // Per PostgreSQL: excess spaces are truncated, other chars cause error
                                const trimmed = value.trimEnd();
                                if (trimmed.length > maxLen) {
                                    throw new ValidationError(`Value too long for type character varying(${maxLen})`);
                                }
                                row[i] = value.substring(0, maxLen);
                            }
                        }
                    } else if (columnType === 'CHAR') {
                        if (valueType !== 'STRING' && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into CHAR column ${table.columns[i].name}`);
                        }
                        if (valueType === 'STRING') {
                            const maxLen = table.columns[i].maxLength || 1;
                            if (value.length > maxLen) {
                                // Per PostgreSQL: excess spaces are truncated, other chars cause error
                                const trimmed = value.trimEnd();
                                if (trimmed.length > maxLen) {
                                    throw new ValidationError(`Value too long for type character(${maxLen})`);
                                }
                            }
                            // CHAR is blank-padded to the specified length
                            const padded = value.substring(0, maxLen).padEnd(maxLen, ' ');
                            // Enforce 16KB limit on the final padded value
                            if (Buffer.byteLength(padded, 'utf8') > MAX_STRING_LENGTH) {
                                throw new ValidationError(`String value exceeds maximum size of 16KB`);
                            }
                            row[i] = padded;
                        }
                    } else if (columnType === 'NUMERIC' || columnType === 'DECIMAL') {
                        // NUMERIC and DECIMAL columns accept both integer and decimal values
                        if (!isNumeric(value) && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into ${columnType} column ${table.columns[i].name}`);
                        }
                    } else if (columnType === 'REAL') {
                        // REAL: 4-byte float with overflow detection
                        if (!isNumeric(value) && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into REAL column ${table.columns[i].name}`);
                        }
                        if (valueType !== 'NULL') {
                            const floatVal = toFloat32(value);
                            // Check for overflow (value becomes Infinity) or non-finite inputs
                            if (!Number.isFinite(floatVal)) {
                                throw new ValidationError(`Value is out of range for REAL (±3.4e38)`);
                            }
                            row[i] = floatVal;
                        }
                    } else if (columnType === 'DOUBLE PRECISION') {
                        // DOUBLE PRECISION: 8-byte float (native JS number)
                        if (!isNumeric(value) && valueType !== 'NULL') {
                            throw new ValidationError(`Cannot insert ${valueType} into DOUBLE PRECISION column ${table.columns[i].name}`);
                        }
                        const floatVal = toFloat(value);
                        if (valueType !== 'NULL' && !Number.isFinite(floatVal)) {
                            throw new ValidationError(`Value is out of range for DOUBLE PRECISION`);
                        }
                        row[i] = floatVal;
                    } else if (columnType === 'DATE') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isDate(value)) {
                            // Already a DateValue from typed literal
                        } else if (valueType === 'STRING') {
                            // Parse string as ISO 8601 date
                            try {
                                row[i] = parseDate(value);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Cannot insert ${valueType} into DATE column ${table.columns[i].name}`);
                        }
                    } else if (columnType === 'TIME') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isTime(value)) {
                            // Already a TimeValue from typed literal
                        } else if (valueType === 'STRING') {
                            try {
                                row[i] = parseTime(value);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Cannot insert ${valueType} into TIME column ${table.columns[i].name}`);
                        }
                    } else if (columnType === 'TIMESTAMP') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isTimestamp(value)) {
                            // Already a TimestampValue from typed literal
                        } else if (valueType === 'STRING') {
                            try {
                                row[i] = parseTimestamp(value);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Cannot insert ${valueType} into TIMESTAMP column ${table.columns[i].name}`);
                        }
                    } else if (columnType === 'TIMESTAMPTZ') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isTimestampTZ(value)) {
                            // Already a TimestampTZValue from typed literal
                        } else if (valueType === 'STRING') {
                            try {
                                row[i] = parseTimestampTZ(value);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Cannot insert ${valueType} into TIMESTAMPTZ column ${table.columns[i].name}`);
                        }
                    } else if (columnType === 'INTERVAL') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isInterval(value)) {
                            // Already an IntervalValue from typed literal
                        } else if (valueType === 'STRING') {
                            try {
                                row[i] = parseInterval(value);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Cannot insert ${valueType} into INTERVAL column ${table.columns[i].name}`);
                        }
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
                        if (!session.transaction.pkSets.has(ast.tableName)) {
                            session.transaction.pkSets.set(ast.tableName, new Set());
                        }
                        const txnPkSet = session.transaction.pkSets.get(ast.tableName);

                        for (const row of rows) {
                            const pkValue = row[pkColIndex];
                            if (pkValue === null || pkValue === undefined) {
                                throw new ValidationError(`NULL value not allowed for primary key column ${pkColName}`);
                            }
                            const encodedPk = encodePrimaryKey(pkValue, pkDataType);
                            const storageKey = `row:${ast.tableName}:${encodedPk}`;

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
                            key = `row:${ast.tableName}:${encodedPk}`;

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
                            key = `row:${ast.tableName}:${encodedPk}`;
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
                });
            }
        } else {
            throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'UPDATE_STATEMENT') {
        const tableName = ast.table.tableName;
        if (!tables.has(tableName)) {
            throw new ValidationError(`Table ${tableName} doesn't exist`);
        }
        const table = tables.get(tableName);
        const tableAlias = ast.table.alias || tableName;

        // Optimization: Process FROM clause ONCE
        let fromData = { rows: [], columns: [] }; // Legacy empty fallback
        let fromRows = [];
        if (ast.from) {
            fromData = await processFromClause(ast.from, tables, lsm);
            // Materialize FROM clause for nested loop
            fromRows = await Array.fromAsync(fromData.iterator);
        }

        const updates = [];
        const pendingUpdates = [];  // Auto-commit batched updates
        const returningRows = [];
        const returningCols = [];

        // Stream rows instead of loading all to memory
        for await (const entry of lsm.scan(`row:${tableName}:`, `row:${tableName}:~`)) {
            const row = fromStorageRow(entry.value);
            const key = entry.key;

            let shouldUpdate = false;
            let contextRow = null;
            let evaluationFromClause = null;

            if (ast.from) {
                evaluationFromClause = {
                    from: {
                        type: 'JOIN_CLAUSE',
                        joinType: 'INNER JOIN',
                        left: { type: 'TABLE_REFERENCE', tableName, alias: ast.table.alias },
                        right: ast.from.from,
                        condition: null
                    }
                };

                for (const joinRow of fromRows) {
                    const fromTableKey = ast.from.from.alias || ast.from.from.tableName;
                    const combinedRow = {
                        [tableAlias]: row,
                        [fromTableKey]: joinRow
                    };

                    const combinedColumns = [
                        ...table.columns.map(c => ({ ...c, tableName, tableAlias })),
                        ...fromData.columns
                    ];

                    if (ast.where) {
                        const conditionResult = evaluateExpression(tables, ast.where.expression, combinedRow, combinedColumns, [], evaluationFromClause);
                        if (conditionResult) {
                            shouldUpdate = true;
                            contextRow = combinedRow;
                            break;
                        }
                    } else {
                        shouldUpdate = true;
                        contextRow = combinedRow;
                        break;
                    }
                }
            } else {
                const combinedColumns = table.columns.map(c => ({ ...c, tableName, tableAlias }));
                evaluationFromClause = {
                    from: { type: 'TABLE_REFERENCE', tableName, alias: ast.table.alias }
                };

                if (ast.where) {
                    const conditionResult = evaluateExpression(tables, ast.where.expression, row, combinedColumns, [], evaluationFromClause);
                    if (conditionResult) {
                        shouldUpdate = true;
                        contextRow = row;
                    }
                } else {
                    shouldUpdate = true;
                    contextRow = row;
                }
            }

            if (shouldUpdate) {
                const newRow = [...row];
                let combinedColumns = table.columns.map(c => ({ ...c, tableName, tableAlias }));
                if (ast.from) {
                    combinedColumns = [...combinedColumns, ...fromData.columns];
                }

                for (const update of ast.updates) {
                    const colName = update.column;
                    const colIndex = table.columns.findIndex(c => c.name === colName);
                    if (colIndex === -1) {
                        throw new ValidationError(`Column ${colName} does not exist in table ${tableName}`);
                    }
                    const colDef = table.columns[colIndex];

                    let newValue;
                    if (update.value.type === 'DEFAULT') {
                        newValue = null;
                    } else {
                        newValue = evaluateExpression(tables, update.value, contextRow, combinedColumns, [], evaluationFromClause);
                    }

                    const valueType = getValueType(newValue);

                    // NOT NULL constraint check
                    if (colDef.notNull && (newValue === null || newValue === undefined)) {
                        throw new ValidationError(`NULL value not allowed for column ${colDef.name}`);
                    }

                    // Integer types with range validation
                    if (colDef.dataType === 'INTEGER' || colDef.dataType === 'INT') {
                        if (valueType !== 'INTEGER' && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                        if (valueType === 'INTEGER' && (newValue < -2147483648 || newValue > 2147483647)) {
                            throw new ValidationError(`Value ${newValue} is out of range for INTEGER (-2147483648 to 2147483647)`);
                        }
                    } else if (colDef.dataType === 'SMALLINT') {
                        if (valueType !== 'INTEGER' && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                        if (valueType === 'INTEGER' && (newValue < -32768 || newValue > 32767)) {
                            throw new ValidationError(`Value ${newValue} is out of range for SMALLINT (-32768 to 32767)`);
                        }
                    } else if (colDef.dataType === 'BIGINT') {
                        // BIGINT accepts both INTEGER and BIGINT values
                        if (!isInteger(newValue) && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                        // Coerce to BigInt for proper 8-byte integer storage
                        if (valueType !== 'NULL') {
                            const bigVal = toBigInt(newValue);
                            if (bigVal < -9223372036854775808n || bigVal > 9223372036854775807n) {
                                throw new ValidationError(`Value ${newValue} is out of range for BIGINT`);
                            }
                            newValue = bigVal;
                        }
                    } else if (colDef.dataType === 'BOOLEAN') {
                        if (valueType !== 'BOOLEAN' && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                    } else if (colDef.dataType === 'TEXT') {
                        if (valueType !== 'STRING' && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                        // 16KB size limit to protect LSM storage from pathologically large values
                        if (valueType === 'STRING' && Buffer.byteLength(newValue, 'utf8') > MAX_STRING_LENGTH) {
                            throw new ValidationError(`String value exceeds maximum size of 16KB`);
                        }
                    } else if (colDef.dataType === 'VARCHAR') {
                        if (valueType !== 'STRING' && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                        if (valueType === 'STRING') {
                            // Enforce 16KB limit regardless of declared length
                            if (Buffer.byteLength(newValue, 'utf8') > MAX_STRING_LENGTH) {
                                throw new ValidationError(`String value exceeds maximum size of 16KB`);
                            }
                            const maxLen = colDef.maxLength;
                            if (maxLen && newValue.length > maxLen) {
                                const trimmed = newValue.trimEnd();
                                if (trimmed.length > maxLen) {
                                    throw new ValidationError(`Value too long for type character varying(${maxLen})`);
                                }
                                newValue = newValue.substring(0, maxLen);
                            }
                        }
                    } else if (colDef.dataType === 'CHAR') {
                        if (valueType !== 'STRING' && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                        if (valueType === 'STRING') {
                            const maxLen = colDef.maxLength || 1;
                            if (newValue.length > maxLen) {
                                const trimmed = newValue.trimEnd();
                                if (trimmed.length > maxLen) {
                                    throw new ValidationError(`Value too long for type character(${maxLen})`);
                                }
                            }
                            const padded = newValue.substring(0, maxLen).padEnd(maxLen, ' ');
                            // Enforce 16KB limit on the final padded value
                            if (Buffer.byteLength(padded, 'utf8') > MAX_STRING_LENGTH) {
                                throw new ValidationError(`String value exceeds maximum size of 16KB`);
                            }
                            newValue = padded;
                        }
                    } else if (colDef.dataType === 'NUMERIC' || colDef.dataType === 'DECIMAL') {
                        if (!isNumeric(newValue) && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                    } else if (colDef.dataType === 'REAL') {
                        // REAL: 4-byte float with overflow detection
                        if (!isNumeric(newValue) && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                        if (valueType !== 'NULL') {
                            const floatVal = toFloat32(newValue);
                            if (!Number.isFinite(floatVal)) {
                                throw new ValidationError(`Value is out of range for REAL (±3.4e38)`);
                            }
                            newValue = floatVal;
                        }
                    } else if (colDef.dataType === 'DOUBLE PRECISION') {
                        // DOUBLE PRECISION: 8-byte float (native JS number)
                        if (!isNumeric(newValue) && valueType !== 'NULL') {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                        const floatVal = toFloat(newValue);
                        if (valueType !== 'NULL' && !Number.isFinite(floatVal)) {
                            throw new ValidationError(`Value is out of range for DOUBLE PRECISION`);
                        }
                        newValue = floatVal;
                    } else if (colDef.dataType === 'DATE') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isDate(newValue)) {
                            // Already a DateValue
                        } else if (valueType === 'STRING') {
                            try {
                                newValue = parseDate(newValue);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                    } else if (colDef.dataType === 'TIME') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isTime(newValue)) {
                            // Already a TimeValue
                        } else if (valueType === 'STRING') {
                            try {
                                newValue = parseTime(newValue);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                    } else if (colDef.dataType === 'TIMESTAMP') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isTimestamp(newValue)) {
                            // Already a TimestampValue
                        } else if (valueType === 'STRING') {
                            try {
                                newValue = parseTimestamp(newValue);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                    } else if (colDef.dataType === 'TIMESTAMPTZ') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isTimestampTZ(newValue)) {
                            // Already a TimestampTZValue
                        } else if (valueType === 'STRING') {
                            try {
                                newValue = parseTimestampTZ(newValue);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                    } else if (colDef.dataType === 'INTERVAL') {
                        if (valueType === 'NULL') {
                            // NULL is allowed
                        } else if (isInterval(newValue)) {
                            // Already an IntervalValue
                        } else if (valueType === 'STRING') {
                            try {
                                newValue = parseInterval(newValue);
                            } catch (e) {
                                throw new ValidationError(e.message);
                            }
                        } else {
                            throw new ValidationError(`Invalid type for ${colName}`);
                        }
                    }

                    newRow[colIndex] = newValue;
                }

                // Detect if PK column was updated
                const pkColName = table.primaryKey;
                const pkColIndex = pkColName ? table.columns.findIndex(c => c.name === pkColName) : -1;
                const pkWasUpdated = pkColIndex >= 0 && ast.updates.some(u => u.column === pkColName);

                if (session && session.transaction) {
                    // In transaction, buffer updates for commit time validation
                    updates.push({ key: key, row: newRow, oldRow: row, pkWasUpdated });
                } else {
                    // Auto-commit mode: collect update entries for batched write
                    const encodedPk = key.split(':').slice(2).join(':');
                    let newEncodedPk = encodedPk;
                    let newKey = key;

                    if (pkWasUpdated) {
                        const newPkValue = newRow[pkColIndex];
                        if (newPkValue === null || newPkValue === undefined) {
                            throw new ValidationError(`NULL value not allowed for primary key column ${pkColName}`);
                        }
                        const pkDataType = table.columns[pkColIndex].dataType;
                        newEncodedPk = encodePrimaryKey(newPkValue, pkDataType);
                        newKey = `row:${tableName}:${newEncodedPk}`;
                    }

                    pendingUpdates.push({
                        key, newKey, row, newRow, encodedPk, newEncodedPk,
                        pkWasUpdated, pkColName
                    });
                }

                if (ast.returning) {
                    const returnRowContext = ast.from ? { [tableAlias]: newRow } : newRow;
                    const retRow = [];

                    ast.returning.forEach((exp) => {
                        const val = evaluateExpression(tables, exp.expression, returnRowContext, combinedColumns, [], evaluationFromClause);

                        const name = exp.alias ? exp.alias.value : (exp.expression.type === 'IDENTIFIER' ? exp.expression.value : '?column?');
                        if (!returningCols.includes(name) && returningCols.length < ast.returning.length) {
                            returningCols.push(name);
                        }

                        if (exp.expression.type === 'ASTERISK') {
                            table.columns.forEach((_col, idx) => {
                                retRow.push(newRow[idx]);
                            });
                        } else {
                            retRow.push(val);
                        }
                    });
                    returningRows.push(retRow);
                }
            }
        }

        // Flush pending auto-commit updates in a single atomic batch
        if (pendingUpdates.length > 0) {
            await commitMutex.runExclusive(async () => {
                const primaryEntries = [];
                const allIndexEntries = new Map();
                const usedNewKeys = new Set();  // Track intra-batch PK conflicts

                for (const update of pendingUpdates) {
                    const { key, newKey, row, newRow, encodedPk, newEncodedPk, pkWasUpdated, pkColName } = update;

                    // Check UNIQUE constraints for the new row values
                    const uniqueViolation = await indexManager.checkUniqueConstraints(newRow, table, tableName, encodedPk);
                    if (uniqueViolation.violated) {
                        throw new ValidationError(`Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`);
                    }

                    // Build index update entries
                    const indexEntries = indexManager.buildUpdateEntriesGrouped(row, newRow, encodedPk, newEncodedPk, table, tableName);
                    for (const [indexName, entries] of indexEntries) {
                        if (!allIndexEntries.has(indexName)) allIndexEntries.set(indexName, []);
                        allIndexEntries.get(indexName).push(...entries);
                    }

                    // Build primary table entries
                    if (pkWasUpdated && newKey !== key) {
                        // Check intra-batch conflict (multiple rows updating to same PK)
                        if (usedNewKeys.has(newKey)) {
                            throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                        }
                        // Check uniqueness on new key in DB
                        const existing = await lsm.get(newKey);
                        if (existing !== null) {
                            throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                        }
                        usedNewKeys.add(newKey);
                        primaryEntries.push({ type: 'del', key: key });
                        primaryEntries.push({ type: 'put', key: newKey, value: toStorageRow(newRow) });
                    } else {
                        primaryEntries.push({ type: 'put', key: key, value: toStorageRow(newRow) });
                    }
                }

                // Single atomic write for all updates
                const lsmBatches = new Map();
                lsmBatches.set('primary', primaryEntries);
                for (const [indexName, entries] of allIndexEntries) {
                    lsmBatches.set(indexName, entries);
                }
                await unifiedWal.multiLSMBatch(lsmBatches);
            });
        }

        // Handle Transaction buffering
        if (session && session.transaction && updates.length > 0) {
            session.transaction.writes.push({
                type: 'UPDATE',
                tableName: tableName,
                updates: updates
            });
        }


        if (ast.returning) {
            const response = {
                status: 'ok',
                rows: returningRows,
                column_names: returningCols
            };
            return `${JSON.stringify(response)}\0`;
        }

        return `{"status":"ok"}\0`;
    } else if (ast.type === 'DELETE_STATEMENT') {
        const tableName = ast.table.tableName;
        if (!tables.has(tableName)) {
            throw new ValidationError(`Table ${tableName} doesn't exist`);
        }
        const table = tables.get(tableName);
        const tableAlias = ast.table.alias || tableName;

        // Process USING clause for cross-table references
        let usingData = { rows: [], columns: [] };
        let usingRows = [];
        if (ast.using) {
            const usingTableName = ast.using.tableName;
            if (!tables.has(usingTableName)) {
                throw new ValidationError(`Table ${usingTableName} in USING clause doesn't exist`);
            }
            usingData = await processFromClause({ type: 'FROM_CLAUSE', from: ast.using }, tables, lsm);
            usingRows = await Array.fromAsync(usingData.iterator);
        }

        const deletes = [];
        const pendingDeletes = [];  // Auto-commit batched deletes
        const returningRows = [];
        const returningCols = [];

        for await (const entry of lsm.scan(`row:${tableName}:`, `row:${tableName}:~`)) {
            const row = fromStorageRow(entry.value);
            const key = entry.key;

            let shouldDelete = false;
            let contextRow = null;
            let evaluationFromClause = null;

            if (ast.using) {
                evaluationFromClause = {
                    from: {
                        type: 'JOIN_CLAUSE',
                        joinType: 'INNER JOIN',
                        left: { type: 'TABLE_REFERENCE', tableName, alias: ast.table.alias },
                        right: ast.using,
                        condition: null
                    }
                };

                for (const usingRow of usingRows) {
                    const usingTableKey = ast.using.alias || ast.using.tableName;
                    const combinedRow = {
                        [tableAlias]: row,
                        [usingTableKey]: usingRow
                    };

                    const combinedColumns = [
                        ...table.columns.map(c => ({ ...c, tableName, tableAlias })),
                        ...usingData.columns
                    ];

                    if (ast.where) {
                        const conditionResult = evaluateExpression(tables, ast.where.expression, combinedRow, combinedColumns, [], evaluationFromClause);
                        if (conditionResult) {
                            shouldDelete = true;
                            contextRow = combinedRow;
                            break;
                        }
                    } else {
                        shouldDelete = true;
                        contextRow = combinedRow;
                        break;
                    }
                }
            } else {
                const combinedColumns = table.columns.map(c => ({ ...c, tableName, tableAlias }));
                evaluationFromClause = {
                    from: { type: 'TABLE_REFERENCE', tableName, alias: ast.table.alias }
                };

                if (ast.where) {
                    const conditionResult = evaluateExpression(tables, ast.where.expression, row, combinedColumns, [], evaluationFromClause);
                    if (conditionResult) {
                        shouldDelete = true;
                        contextRow = row;
                    }
                } else {
                    shouldDelete = true;
                    contextRow = row;
                }
            }

            if (shouldDelete) {
                if (session && session.transaction) {
                    // Buffer deletes for commit-time OCC validation
                    deletes.push({ key: key, oldRow: row });
                } else {
                    // Auto-commit mode: collect delete entries for batched write
                    const encodedPk = key.split(':').slice(2).join(':');
                    pendingDeletes.push({ key, row, encodedPk });
                }

                if (ast.returning) {
                    let combinedColumns = table.columns.map(c => ({ ...c, tableName, tableAlias }));
                    if (ast.using) {
                        combinedColumns = [...combinedColumns, ...usingData.columns];
                    }
                    const returnRowContext = ast.using ? contextRow : row;
                    const retRow = [];

                    ast.returning.forEach((exp) => {
                        const val = evaluateExpression(tables, exp.expression, returnRowContext, combinedColumns, [], evaluationFromClause);

                        const name = exp.alias ? exp.alias.value : (exp.expression.type === 'IDENTIFIER' ? exp.expression.value : '?column?');
                        if (!returningCols.includes(name) && returningCols.length < ast.returning.length) {
                            returningCols.push(name);
                        }

                        if (exp.expression.type === 'ASTERISK') {
                            table.columns.forEach((_col, idx) => {
                                retRow.push(row[idx]);
                            });
                        } else {
                            retRow.push(val);
                        }
                    });
                    returningRows.push(retRow);
                }
            }
        }

        // Flush pending auto-commit deletes in a single atomic batch
        if (pendingDeletes.length > 0) {
            await commitMutex.runExclusive(async () => {
                const primaryEntries = [];
                const allIndexEntries = new Map();

                for (const del of pendingDeletes) {
                    const { key, row, encodedPk } = del;

                    // Build index delete entries
                    const indexEntries = indexManager.buildDeleteEntriesGrouped(row, encodedPk, table, tableName);
                    for (const [indexName, entries] of indexEntries) {
                        if (!allIndexEntries.has(indexName)) allIndexEntries.set(indexName, []);
                        allIndexEntries.get(indexName).push(...entries);
                    }

                    primaryEntries.push({ type: 'del', key: key });
                }

                // Single atomic write for all deletes
                const lsmBatches = new Map();
                lsmBatches.set('primary', primaryEntries);
                for (const [indexName, entries] of allIndexEntries) {
                    lsmBatches.set(indexName, entries);
                }
                await unifiedWal.multiLSMBatch(lsmBatches);
            });
        }

        // Handle Transaction buffering
        if (session && session.transaction && deletes.length > 0) {
            session.transaction.writes.push({
                type: 'DELETE',
                tableName: tableName,
                deletes: deletes
            });
        }

        if (ast.returning) {
            const response = {
                status: 'ok',
                rows: returningRows,
                column_names: returningCols
            };
            return `${JSON.stringify(response)}\0`;
        }

        return `{"status":"ok"}\0`;
    } else if (ast.type === 'CREATE_INDEX_STATEMENT') {
        // Validate table exists
        if (!tables.has(ast.tableName)) {
            throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
        }
        const table = tables.get(ast.tableName);

        // Build index definition from AST
        const indexDef = {
            name: ast.indexName,
            tableName: ast.tableName,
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
            unifiedWal.register(`idx:${indexDef.name}`, index.lsm);

            // Persist to catalog (clears pending)
            await catalog.createIndex(indexDef);
        } catch (err) {
            // Cleanup orphaned index files and catalog pending marker
            await indexManager.cleanupOrphanedIndex(indexDef.name);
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

        // Mark pending for crash recovery - ensures drop completes on restart
        await catalog.markIndexPending(indexName, 'DROP');

        // Unregister from UnifiedWal first (prevent new writes)
        unifiedWal.unregister(`idx:${indexName}`);

        // Drop from IndexManager (closes LSM, cleans up files)
        await indexManager.dropIndex(indexName, ifExists);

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

    } else if (ast.type === 'DESCRIBE_STATEMENT') {
        const result = SystemTables.describeTable(catalog, ast.tableName);
        if (!result) throw new ValidationError(`Table ${ast.tableName} doesn't exist`);

        const rowsStr = result.rows.map(row =>
            '[' + row.map(v => v === null ? 'null' : JSON.stringify(v)).join(', ') + ']'
        ).join(', ');
        const colNamesStr = result.columnNames.map(n => `"${n}"`).join(', ');
        const colTypesStr = result.columnTypes.map(t => `"${t}"`).join(', ');
        return `{"status":"ok","rows":[${rowsStr}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;

    } else {
        const fromClause = ast.expressions.find(exp => exp.type === 'FROM_CLAUSE');

        if (fromClause) {
            const { columns, iterator } = await processFromClause(fromClause, tables, lsm);

            const rawSelectExpressions = ast.expressions.filter(exp => exp.type === 'SELECT_EXPRESSION');
            const selectExpressions = [];
            for (const exp of rawSelectExpressions) {
                if (exp.expression.type === 'ASTERISK') {
                    // Expand * to all columns from all tables
                    columns.forEach(col => {
                        selectExpressions.push({
                            type: 'SELECT_EXPRESSION',
                            expression: {
                                type: 'SCOPED_IDENTIFIER',
                                table: col.tableAlias || col.tableName,
                                attribute: col.name
                            }
                        });
                    });
                } else if (exp.expression.type === 'QUALIFIED_ASTERISK') {
                    // Expand table.* to only that table's columns
                    const targetTable = exp.expression.table.toLowerCase();
                    const matchingCols = columns.filter(col => (col.tableAlias || col.tableName).toLowerCase() === targetTable);

                    // Validate that the table exists in the FROM clause (matches PostgreSQL behavior)
                    if (matchingCols.length === 0) {
                        throw new ValidationError(`missing FROM-clause entry for table '${exp.expression.table}'`);
                    }

                    matchingCols.forEach(col => {
                        selectExpressions.push({
                            type: 'SELECT_EXPRESSION',
                            expression: {
                                type: 'SCOPED_IDENTIFIER',
                                table: col.tableAlias || col.tableName,
                                attribute: col.name
                            }
                        });
                    });
                } else {
                    selectExpressions.push(exp);
                }
            }

            // --- STREAMING PIPELINE ---------------------------

            let pipeline = iterator;

            const whereClause = ast.expressions.find(exp => exp.type === 'WHERE_CLAUSE');
            if (whereClause) {
                if (hasAggregates(whereClause.expression)) {
                    throw new ValidationError('Aggregate functions cannot be used in WHERE clause. Use HAVING instead.');
                }

                // WHERE cannot see SELECT aliases
                const conditionType = getExpressionDataType(whereClause.expression, columns, fromClause, [], tables);
                if (conditionType !== 'BOOLEAN' && conditionType !== 'NULL') {
                    throw new ValidationError(`WHERE clause must evaluate to a boolean, but got ${conditionType}`);
                }
            }

            if (fromClause) {
                selectExpressions.forEach(se => {
                    getExpressionDataType(se.expression, columns, fromClause, [], tables);
                });
            }

            const groupByClause = ast.expressions.find(exp => exp.type === 'GROUP_BY_CLAUSE');
            if (groupByClause) {
                groupByClause.groupByExpressions.forEach(exp => {
                    getExpressionDataType(exp, columns, fromClause, [], tables);
                });

                selectExpressions.forEach(se => {
                    if (!isValidGroupByReference(se.expression, groupByClause.groupByExpressions, columns)) {
                        let invalidCol = "Expression";
                        if (se.expression.type === 'IDENTIFIER') invalidCol = `Column '${se.expression.value}'`;
                        throw new ValidationError(`${invalidCol} must be in GROUP BY clause or be used in an aggregate function`);
                    }
                });
            }

            selectExpressions.forEach(se => {
                try {
                    validateNoNestedAggregates(se.expression);
                } catch (e) {
                    throw new ValidationError(e.message);
                }
            });

            const havingClause = ast.expressions.find(exp => exp.type === 'HAVING_CLAUSE');
            if (havingClause) {
                try {
                    validateNoNestedAggregates(havingClause.expression);
                } catch (e) {
                    throw new ValidationError(e.message);
                }

                // HAVING cannot see SELECT aliases (strict SQL scoping)
                const havingType = getExpressionDataType(havingClause.expression, columns, fromClause, [], tables);
                if (havingType !== 'BOOLEAN' && havingType !== 'NULL') {
                    throw new ValidationError(`HAVING clause must evaluate to a boolean, but got ${havingType}`);
                }

                if (groupByClause) {
                    if (!isValidGroupByReference(havingClause.expression, groupByClause.groupByExpressions, columns)) {
                        throw new ValidationError(`HAVING clause expression not in GROUP BY key`);
                    }
                } else {
                    // HAVING without GROUP BY requires aggregates (implicit single group)
                    if (!isValidGroupByReference(havingClause.expression, [], columns)) {
                        throw new ValidationError(`HAVING clause with no GROUP BY must utilize aggregate functions`);
                    }
                }
            }

            const orderByClause = ast.expressions.find(exp => exp.type === 'ORDER_BY_CLAUSE');
            if (orderByClause) {
                orderByClause.orderByExpressions.forEach(od => {
                    try { validateNoNestedAggregates(od.expression); }
                    catch (e) { throw new ValidationError(e.message); }

                    if (groupByClause) {
                        // ORDER BY can reference SELECT aliases
                        let exprToCheck = od.expression;
                        if (exprToCheck.type === 'IDENTIFIER') {
                            const aliasMatch = selectExpressions.find(se => se.alias && se.alias.value.toLowerCase() === exprToCheck.value.toLowerCase());
                            if (aliasMatch) {
                                exprToCheck = aliasMatch.expression;
                            }
                        }

                        if (!isValidGroupByReference(exprToCheck, groupByClause.groupByExpressions, columns)) {
                            throw new ValidationError(`ORDER BY expression not in GROUP BY key`);
                        }
                    }
                });
            }

            if (whereClause) {
                pipeline = streamFilter(pipeline, async (row) => {
                    const conditionResult = evaluateExpression(tables, whereClause.expression, row, columns, [], fromClause);
                    if (typeof conditionResult !== 'boolean' && conditionResult !== null) {
                        throw new ValidationError(`WHERE clause must evaluate to a boolean, but got ${typeof conditionResult}`);
                    }
                    return conditionResult === true;
                });
            }

            // orderByClause already declared above
            // havingClause already declared above
            const selectHasAggregates = hasAggregates(selectExpressions);

            let finalRows = [];
            let skipFinalLimit = false;

            // BLOCKING OPERATION CHECK
            if (orderByClause || groupByClause || selectHasAggregates || (havingClause && hasAggregates(havingClause.expression))) {
                // We MUST materialize to sort/group
                const rows = await Array.fromAsync(pipeline);

                if (rows.length === 0) {
                    // Special handling for aggregation on empty set
                    if (groupByClause || selectHasAggregates || (havingClause && hasAggregates(havingClause.expression))) {
                        let dummyRow;
                        if (fromClause && fromClause.from.type === 'JOIN_CLAUSE') {
                            dummyRow = {};
                            columns.forEach(c => {
                                const tableName = c.tableAlias || c.tableName;
                                if (!dummyRow[tableName]) dummyRow[tableName] = [];
                                dummyRow[tableName].push(null);
                            });
                        } else {
                            dummyRow = columns.map(() => null);
                        }
                        // processGroupBy expects an array of rows, even if empty, for aggregate initialization
                        // If no GROUP BY, it's a single aggregate row for the whole empty set
                        finalRows = processGroupBy([], groupByClause, tables, columns, selectExpressions, fromClause);

                        if (havingClause) {
                            finalRows = finalRows.filter(group => {
                                const result = evaluateExpression(tables, havingClause.expression, group, columns, [], fromClause);
                                if (typeof result !== 'boolean' && result !== null) { throw new ValidationError('HAVING must be boolean'); }
                                return result === true;
                            });
                        }
                    }
                } else {
                    if (groupByClause || selectHasAggregates || (havingClause && hasAggregates(havingClause.expression))) {
                        const groupByExpressions = groupByClause ? groupByClause.groupByExpressions : [];

                        for (const selectExp of selectExpressions) {
                            if (!isValidGroupByReference(selectExp.expression, groupByExpressions, columns)) {
                                throw new ValidationError(`Expression not in GROUP BY key`);
                            }
                        }

                        if (havingClause) {
                            if (!isValidGroupByReference(havingClause.expression, groupByExpressions, columns)) {
                                throw new ValidationError(`HAVING clause expression not in GROUP BY key`);
                            }
                        }

                        if (orderByClause) {
                            for (const orderByExp of orderByClause.orderByExpressions) {
                                let exprToCheck = orderByExp.expression;
                                if (exprToCheck.type === 'IDENTIFIER') {
                                    const aliasMatch = selectExpressions.find(se => se.alias && se.alias.value.toLowerCase() === exprToCheck.value.toLowerCase());
                                    if (aliasMatch) {
                                        exprToCheck = aliasMatch.expression;
                                    }
                                }
                                if (!isValidGroupByReference(exprToCheck, groupByExpressions, columns)) {
                                    throw new ValidationError(`ORDER BY expression not in GROUP BY key`);
                                }
                            }
                        }

                        // Process GroupBy
                        let groupedRows = processGroupBy(rows, groupByClause, tables, columns, selectExpressions, fromClause);

                        // Process Having
                        if (havingClause) {
                            groupedRows = groupedRows.filter(group => {
                                const result = evaluateExpression(tables, havingClause.expression, group, columns, [], fromClause);
                                if (typeof result !== 'boolean' && result !== null) { throw new ValidationError('HAVING must be boolean'); }
                                return result === true;
                            });
                        }

                        finalRows = groupedRows;
                    } else {
                        finalRows = rows;
                    }
                }

                // General Validation for ORDER BY (even without GROUP BY)
                if (orderByClause) {
                    for (const orderByExp of orderByClause.orderByExpressions) {
                        let exprToCheck = orderByExp.expression;
                        if (exprToCheck.type === 'IDENTIFIER') {
                            const aliasMatch = selectExpressions.find(se => se.alias && se.alias.value.toLowerCase() === exprToCheck.value.toLowerCase());
                            if (aliasMatch) {
                                exprToCheck = aliasMatch.expression; // It's valid if it matches an alias
                            } else {
                                // Check if it matches a column in 'columns'
                                const colMatch = columns.some(c => c.name === exprToCheck.value);
                                if (!colMatch) {
                                    throw new ValidationError(`ORDER BY column '${exprToCheck.value}' does not exist`);
                                }
                            }
                        }
                    }
                }

                // Apply Order By
                if (orderByClause) {
                    finalRows.sort((rowA, rowB) => {
                        for (const orderByExp of orderByClause.orderByExpressions) {
                            const valueA = evaluateExpression(tables, orderByExp.expression, rowA, columns, selectExpressions, fromClause, true);
                            const valueB = evaluateExpression(tables, orderByExp.expression, rowB, columns, selectExpressions, fromClause, true);
                            // Use compareValues for Decimal-aware comparison
                            let comparison = 0;
                            if (valueA === null && valueB !== null) comparison = 1;
                            else if (valueA !== null && valueB === null) comparison = -1;
                            else comparison = compareValues(valueA, valueB);

                            if (orderByExp.order === 'DESC') comparison *= -1;
                            if (comparison !== 0) return comparison;
                        }
                        return 0;
                    });
                }
            } else {
                // PURE STREAMING PATH
                const limitClause = ast.expressions.find(exp => exp.type === 'LIMIT_CLAUSE');
                if (limitClause) {
                    try {
                        const offset = evaluateExpression(tables, limitClause.offset, null, columns, selectExpressions, fromClause) ?? 0;
                        const limit = evaluateExpression(tables, limitClause.limit, null, columns, selectExpressions, fromClause);

                        if (typeof offset === 'number' && (limit === null || typeof limit === 'number')) {
                            if (offset < 0) throw new ValidationError('OFFSET must be non-negative');
                            if (limit !== null && limit < 0) throw new ValidationError('LIMIT must be non-negative');

                            if (offset > 0) pipeline = streamSkip(pipeline, offset);
                            if (limit !== null) pipeline = streamTake(pipeline, limit);
                            skipFinalLimit = true;
                        }
                    } catch (e) {
                        if (e instanceof ValidationError) throw e;
                        // Fallback to blocking limit only if evaluation failed due to missing context (e.g. correlated)
                    }
                }

                // Materialize at the end for response (for now)
                finalRows = await Array.fromAsync(pipeline);
            }

            // Apply LIMIT / OFFSET
            const limitClause = ast.expressions.find(exp => exp.type === 'LIMIT_CLAUSE');
            if (limitClause && !skipFinalLimit) {
                if (limitClause.limit.type === 'IDENTIFIER' || limitClause.offset.type === 'IDENTIFIER') {
                    throw new ValidationError('Expected a number or null but got an IDENTIFIER');
                }

                if (limitClause.limit.type === 'LITERAL' && !['NUMBER', 'NULL'].includes(limitClause.limit.dataType)) {
                    throw new ValidationError(`Expected a number or null but got a ${limitClause.limit.dataType}`);
                }

                if (limitClause.offset.type === 'LITERAL' && !['NUMBER', 'NULL'].includes(limitClause.offset.dataType)) {
                    throw new ValidationError(`Expected a number or null but got a ${limitClause.offset.dataType}`);
                }

                if (hasAggregates(limitClause.limit) || hasAggregates(limitClause.offset)) {
                    throw new ValidationError('Aggregate function cannot be used in LIMIT/OFFSET');
                }

                // Evaluate limit/offset. Requires a 'context' row? Usually constants.
                // Legacy used filteredRows[0].
                const ctx = finalRows.length > 0 ? finalRows[0] : null;

                const offset = evaluateExpression(tables, limitClause.offset, ctx, columns, selectExpressions, fromClause) ?? 0;
                const limit = evaluateExpression(tables, limitClause.limit, ctx, columns, selectExpressions, fromClause);

                finalRows = finalRows.slice(offset, limit !== null ? offset + limit : undefined);
            }

            // Final Projection
            const evaluatedRows = finalRows.map(row => {
                return selectExpressions
                    .map(exp => evaluateExpression(tables, exp.expression, row, columns, selectExpressions, fromClause));
            });

            // Use expanded selectExpressions for column names (handles * expansion)
            const columnNamesToReturn = selectExpressions
                .map(exp => {
                    if (exp.alias) {
                        return exp.alias.value;
                    } else if (exp.expression.type === 'SCOPED_IDENTIFIER') {
                        return exp.expression.attribute.toLowerCase();
                    } else if (exp.expression.type === 'IDENTIFIER') {
                        return exp.expression.value;
                    } else {
                        return '';
                    }
                });
            const columnNamesStr = columnNamesToReturn.map(column => `"${column}"`).join(', ');
            const result = evaluatedRows
                .map(row => {
                    if (!Array.isArray(row)) row = [row];
                    return '[' + row.map(value => (value === null || value === undefined) ? 'null' : JSON.stringify(toOutputValue(value))).join(', ') + ']'
                })
                .join(', ');

            // Determine column types from the select expressions for accuracy (PostgreSQL style)
            const columnTypes = selectExpressions.map(se => getExpressionDataType(se.expression, columns, fromClause, selectExpressions, tables));
            const columnTypesStr = columnTypes.map(t => `"${t}"`).join(', ');

            return `{"status":"ok","rows":[${result}],"column_names":[${columnNamesStr}],"column_types":[${columnTypesStr}]}\0`;
        } else {
            // NO FROM CLAUSE (SELECT 1)
            const values = ast.expressions.map(selectExpression => evaluateExpression(tables, selectExpression.expression));
            const columnNames = ast.expressions
                .filter(exp => exp.alias)
                .map(exp => `"${exp.alias.value}"`);
            const columnNamesStr = columnNames.join(', ');
            const result = values.map(value => value === null ? 'null' : JSON.stringify(toOutputValue(value))).join(', ');

            // Determine column types from the select expressions for accuracy
            const columnTypes = ast.expressions.map(se => getExpressionDataType(se.expression, [], null, ast.expressions, tables));
            const columnTypesStr = columnTypes.map(t => `"${t}"`).join(', ');

            return `{"status":"ok","rows":[[${result}]],"column_names":[${columnNamesStr}],"column_types":[${columnTypesStr}]}\0`;
        }
    }
}

/**
 * Graceful shutdown: flush all data to SSTables, truncate WAL, close resources.
 * Called by the server's signal handler on SIGTERM/SIGINT.
 */
export async function shutdown() {
    await unifiedWal.close();
    await lsm.close();
}
