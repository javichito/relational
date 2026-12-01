import ValidationError from './errors/ValidationError.js';

/**
 * Empty write summary used when validating read-only SERIALIZABLE transactions at COMMIT.
 * @returns {{ writtenKeys: Set<string>, writtenTables: Set<string>, insertedTables: Set<string>, writtenIndexKeys: Map<string, Set<string>> }}
 */
export function createEmptyWriteSummary() {
    return {
        writtenKeys: new Set(),
        writtenTables: new Set(),
        insertedTables: new Set(),
        writtenIndexKeys: new Map()
    };
}

/**
 * Per-database Serializable Snapshot Isolation (SSI) coordinator using SIREAD predicate locks
 * and rw-antidependency dangerous-structure detection (Cahill / PostgreSQL SSI).
 *
 * Only `SERIALIZABLE` transactions register with `SsiManager`, so `READ COMMITTED`,
 * `REPEATABLE READ`, and autocommit workloads incur zero tracking overhead.
 */
export class SsiManager {
    constructor() {
        /** @type {Map<number, Object>} */
        this.activeSxacts = new Map();
        /** @type {Map<number, Object>} */
        this.committedSxacts = new Map();
    }

    /**
     * Register a `SERIALIZABLE` transaction when its MVCC snapshot is pinned.
     * @param {number} txId - Transaction identifier
     * @param {number} readTs - Pinned MVCC snapshot timestamp
     */
    registerTransaction(txId, readTs) {
        if (this.activeSxacts.has(txId)) {
            return;
        }
        this.activeSxacts.set(txId, {
            txId,
            readTs,
            commitTs: null,
            state: 'ACTIVE',
            readKeys: new Set(),
            readTables: new Set(),
            readIndexRanges: [],
            readIndexRangeKeys: new Set(),
            writtenKeys: new Set(),
            writtenTables: new Set(),
            insertedTables: new Set(),
            writtenIndexKeys: new Map(),
            inConflicts: new Set(),
            outConflicts: new Set(),
            hasCommittedInConflict: false,
            hasCommittedOutConflict: false,
            _edgesApplied: false
        });
    }

    /**
     * Record a tuple-level `SIREAD` lock on a specific logical row key and detect
     * outgoing rw-antidependencies against concurrently committed writers.
     * @param {number} txId - Active `SERIALIZABLE` transaction identifier
     * @param {string} key - Logical row key (`row:{schema}.{table}:{encodedPk}`)
     */
    recordReadKey(txId, key) {
        const reader = this.activeSxacts.get(txId);
        if (!reader || !key) {
            return;
        }
        if (reader.readKeys.has(key)) {
            return;
        }
        reader.readKeys.add(key);

        for (const writer of this._iterCommittedOrCommitting()) {
            if (writer.txId === txId || writer.commitTs <= reader.readTs) {
                continue;
            }
            if (writer.writtenKeys.has(key)) {
                this._addEdge(reader, writer);
            }
        }
    }

    /**
     * Record a relation-level `SIREAD` lock for a full sequential scan (catching both
     * row modifications and phantom inserts even when 0 rows existed at scan time).
     * @param {number} txId - Active `SERIALIZABLE` transaction identifier
     * @param {string} qualifiedTable - Schema-qualified table name (`{schema}.{table}`)
     */
    recordTableScan(txId, qualifiedTable) {
        const reader = this.activeSxacts.get(txId);
        if (!reader || !qualifiedTable) {
            return;
        }
        if (reader.readTables.has(qualifiedTable)) {
            return;
        }
        reader.readTables.add(qualifiedTable);

        for (const writer of this._iterCommittedOrCommitting()) {
            if (writer.txId === txId || writer.commitTs <= reader.readTs) {
                continue;
            }
            if (writer.writtenTables.has(qualifiedTable)) {
                this._addEdge(reader, writer);
            }
        }
    }

    /**
     * Record an index-range `SIREAD` predicate lock `[startKey, endKey)` for a secondary
     * index scan, catching phantom inserts and indexed-column updates within the scanned
     * predicate while allowing disjoint indexed transactions to commit without conflict.
     * @param {number} txId - Active `SERIALIZABLE` transaction identifier
     * @param {string} indexName - Qualified index identifier (`idx:{schema}.{index}`)
     * @param {string} startKey - Inclusive lower bound index key
     * @param {string} endKey - Exclusive upper bound index key
     */
    recordIndexRange(txId, indexName, startKey, endKey) {
        const reader = this.activeSxacts.get(txId);
        if (!reader || !indexName || startKey >= endKey) {
            return;
        }
        const rangeSig = `${indexName}\0${startKey}\0${endKey}`;
        if (reader.readIndexRangeKeys.has(rangeSig)) {
            return;
        }
        reader.readIndexRangeKeys.add(rangeSig);
        reader.readIndexRanges.push({ indexName, startKey, endKey });

        for (const writer of this._iterCommittedOrCommitting()) {
            if (writer.txId === txId || writer.commitTs <= reader.readTs) {
                continue;
            }
            const writtenKeys = writer.writtenIndexKeys.get(indexName);
            if (!writtenKeys) {
                continue;
            }
            for (const idxKey of writtenKeys) {
                if (idxKey >= startKey && idxKey < endKey) {
                    this._addEdge(reader, writer);
                    break;
                }
            }
        }
    }

    /**
     * Validate that committing `txId` with `writeSummary` at `tentativeCommitTs` does not
     * complete a dangerous rw-antidependency structure (`T1 --rw--> T2 --rw--> T3`).
     *
     * Must be invoked inside `commitMutex` BEFORE WAL writes or `publishCommitTs`.
     * Does not mutate committed state; call `finalizeCommit()` once storage persistence succeeds.
     *
     * @param {number} txId - Committing `SERIALIZABLE` transaction identifier
     * @param {{ writtenKeys: Set<string>, writtenTables: Set<string>, insertedTables: Set<string>, writtenIndexKeys: Map<string, Set<string>> }} writeSummary
     * @param {number} tentativeCommitTs - Candidate commit timestamp (or `lastCommittedTs` for read-only)
     * @returns {{ newIn: Set<number>, newOut: Set<number> }|null} Verified edges to apply on finalize, or `null` if unregistered
     */
    validateCommit(txId, writeSummary, tentativeCommitTs) {
        const tx = this.activeSxacts.get(txId);
        if (!tx) {
            return null;
        }

        const newIn = new Set();
        const newOut = new Set();
        const hasWrites =
            writeSummary.writtenKeys.size > 0 ||
            writeSummary.writtenTables.size > 0 ||
            writeSummary.insertedTables.size > 0;

        // Outgoing edges (tx --rw--> O) against committed or in-flight committing writers newer than tx's snapshot
        for (const other of this._iterCommittedOrCommitting()) {
            if (other.txId === txId) {
                continue;
            }
            if (other.commitTs > tx.readTs && this._hasReadWriteConflict(tx, other)) {
                newOut.add(other.txId);
            }
        }

        // Incoming edges (O --rw--> tx) against every active or committed reader whose snapshot precedes our commit
        if (hasWrites) {
            for (const other of this.activeSxacts.values()) {
                if (other.txId === txId) {
                    continue;
                }
                if (other.readTs < tentativeCommitTs && this._hasReadWriteConflict(other, writeSummary)) {
                    newIn.add(other.txId);
                }
            }
            for (const other of this.committedSxacts.values()) {
                if (other.txId === txId) {
                    continue;
                }
                if (other.readTs < tentativeCommitTs && this._hasReadWriteConflict(other, writeSummary)) {
                    newIn.add(other.txId);
                }
            }
        }

        const allIn = new Set();
        for (const id of tx.inConflicts) {
            if (this.activeSxacts.has(id) || this.committedSxacts.has(id)) {
                allIn.add(id);
            }
        }
        for (const id of newIn) {
            allIn.add(id);
        }

        const allOut = new Set();
        for (const id of tx.outConflicts) {
            if (this.activeSxacts.has(id) || this.committedSxacts.has(id)) {
                allOut.add(id);
            }
        }
        for (const id of newOut) {
            allOut.add(id);
        }

        // Dangerous structure criterion (a): tx is the pivot (in -> tx -> committed/committing out)
        if (allIn.size > 0) {
            for (const outId of allOut) {
                if (this._getCommittedOrCommitting(outId)) {
                    throw new ValidationError(
                        'could not serialize access due to read/write dependencies among transactions',
                        '40001'
                    );
                }
            }
        }

        // Dangerous structure criterion (b): an already-committed/committing predecessor p is the pivot
        // (x -> p -> tx) where x is still concurrent with tx (active or committed after tx.readTs).
        for (const inId of allIn) {
            const pred = this._getCommittedOrCommitting(inId);
            if (!pred || pred.inConflicts.size === 0) {
                continue;
            }
            for (const xId of pred.inConflicts) {
                if (this.activeSxacts.has(xId)) {
                    throw new ValidationError(
                        'could not serialize access due to read/write dependencies among transactions',
                        '40001'
                    );
                }
                const xCommitted = this.committedSxacts.get(xId);
                if (xCommitted && xCommitted.commitTs > tx.readTs) {
                    throw new ValidationError(
                        'could not serialize access due to read/write dependencies among transactions',
                        '40001'
                    );
                }
            }
        }

        // Dangerous structure criterion (c): an already-committed/committing successor p is the pivot (tx -> p -> y),
        // honoring sticky summary flags preserved across _pruneCommitted().
        for (const outId of allOut) {
            const succ = this._getCommittedOrCommitting(outId);
            if (succ && (succ.outConflicts.size > 0 || succ.hasCommittedOutConflict)) {
                throw new ValidationError(
                    'could not serialize access due to read/write dependencies among transactions',
                    '40001'
                );
            }
        }

        return { newIn, newOut };
    }

    /**
     * Stage a validated `SERIALIZABLE` transaction as `COMMITTING` while WAL/replication
     * durability is in flight, keeping it in `activeSxacts` so failed durability aborts cleanly
     * without leaking into `committedSxacts` while still exposing its write set to concurrent validators.
     * @param {number} txId - Committing transaction identifier
     * @param {{ writtenKeys: Set<string>, writtenTables: Set<string>, insertedTables: Set<string>, writtenIndexKeys: Map<string, Set<string>> }} writeSummary
     * @param {number} commitTs - Allocated candidate commit timestamp
     * @param {{ newIn: Set<number>, newOut: Set<number> }|null} validatedEdges - Result from `validateCommit()`
     */
    stageCommit(txId, writeSummary, commitTs, validatedEdges) {
        const tx = this.activeSxacts.get(txId);
        if (!tx) {
            return;
        }

        tx.writtenKeys = writeSummary.writtenKeys;
        tx.writtenTables = writeSummary.writtenTables;
        tx.insertedTables = writeSummary.insertedTables;
        tx.writtenIndexKeys = writeSummary.writtenIndexKeys;
        tx.commitTs = commitTs;
        tx.state = 'COMMITTING';

        if (!tx._edgesApplied && validatedEdges) {
            this._applyValidatedEdges(tx, validatedEdges);
        }
    }

    /**
     * Transition a validated `SERIALIZABLE` transaction to `COMMITTED` after WAL persistence
     * and `publishCommitTs`, applying verified rw-edges and pruning obsolete history.
     * @param {number} txId - Committed transaction identifier
     * @param {{ writtenKeys: Set<string>, writtenTables: Set<string>, insertedTables: Set<string>, writtenIndexKeys: Map<string, Set<string>> }} writeSummary
     * @param {number} commitTs - Published commit timestamp (or `lastCommittedTs` for read-only)
     * @param {{ newIn: Set<number>, newOut: Set<number> }|null} validatedEdges - Result from `validateCommit()`
     */
    finalizeCommit(txId, writeSummary, commitTs, validatedEdges) {
        const tx = this.activeSxacts.get(txId);
        if (!tx) {
            return;
        }

        tx.writtenKeys = writeSummary.writtenKeys;
        tx.writtenTables = writeSummary.writtenTables;
        tx.insertedTables = writeSummary.insertedTables;
        tx.writtenIndexKeys = writeSummary.writtenIndexKeys;
        tx.commitTs = commitTs;
        tx.state = 'COMMITTED';

        if (!tx._edgesApplied && validatedEdges) {
            this._applyValidatedEdges(tx, validatedEdges);
        }

        this.activeSxacts.delete(txId);
        this.committedSxacts.set(txId, tx);
        this._pruneCommitted();
    }

    /**
     * Abort and remove an active `SERIALIZABLE` transaction, cleaning all rw-conflict
     * references held by neighboring transactions and pruning obsolete committed entries.
     * Safe to call multiple times or for unregistered transactions.
     * @param {number} txId - Aborted transaction identifier
     */
    abortTransaction(txId) {
        const tx = this.activeSxacts.get(txId);
        if (!tx) {
            return;
        }
        tx.state = 'ABORTED';
        this.activeSxacts.delete(txId);
        this._detachTxFromNeighbors(txId);
        this._pruneCommitted();
    }

    /**
     * Return the number of active tracked `SERIALIZABLE` transactions.
     * @returns {number}
     */
    getActiveCount() {
        return this.activeSxacts.size;
    }

    /**
     * Return the number of retained committed `SERIALIZABLE` transactions awaiting pruning.
     * @returns {number}
     */
    getCommittedCount() {
        return this.committedSxacts.size;
    }

    /**
     * Clear all SSI tracking state on database close.
     */
    close() {
        this.activeSxacts.clear();
        this.committedSxacts.clear();
    }

    *_iterCommittedOrCommitting() {
        yield* this.committedSxacts.values();
        for (const active of this.activeSxacts.values()) {
            if (active.state === 'COMMITTING') {
                yield active;
            }
        }
    }

    _getCommittedOrCommitting(txId) {
        const committed = this.committedSxacts.get(txId);
        if (committed) {
            return committed;
        }
        const active = this.activeSxacts.get(txId);
        return active && active.state === 'COMMITTING' ? active : null;
    }

    _applyValidatedEdges(tx, validatedEdges) {
        tx._edgesApplied = true;
        for (const inId of validatedEdges.newIn) {
            const other = this.activeSxacts.get(inId) || this.committedSxacts.get(inId);
            if (other) {
                this._addEdge(other, tx);
            }
        }
        for (const outId of validatedEdges.newOut) {
            const other = this._getCommittedOrCommitting(outId);
            if (other) {
                this._addEdge(tx, other);
            }
        }
    }

    /**
     * Record directed rw-antidependency edge `reader --rw--> writer`.
     * @param {Object} reader
     * @param {Object} writer
     * @private
     */
    _addEdge(reader, writer) {
        reader.outConflicts.add(writer.txId);
        writer.inConflicts.add(reader.txId);
    }

    /**
     * Check whether `reader`'s SIREAD locks overlap with `writer`'s write set.
     * @param {Object} reader - Sxact with `readKeys`, `readTables`, `readIndexRanges`
     * @param {Object} writer - Sxact or writeSummary with `writtenKeys`, `writtenTables`, `writtenIndexKeys`
     * @returns {boolean}
     * @private
     */
    _hasReadWriteConflict(reader, writer) {
        if (reader.readKeys.size > 0 && writer.writtenKeys.size > 0) {
            const [smaller, larger] = reader.readKeys.size <= writer.writtenKeys.size
                ? [reader.readKeys, writer.writtenKeys]
                : [writer.writtenKeys, reader.readKeys];
            for (const key of smaller) {
                if (larger.has(key)) {
                    return true;
                }
            }
        }

        if (reader.readTables.size > 0 && writer.writtenTables.size > 0) {
            for (const table of reader.readTables) {
                if (writer.writtenTables.has(table)) {
                    return true;
                }
            }
        }

        if (reader.readIndexRanges.length > 0 && writer.writtenIndexKeys.size > 0) {
            for (const range of reader.readIndexRanges) {
                const idxKeys = writer.writtenIndexKeys.get(range.indexName);
                if (!idxKeys) {
                    continue;
                }
                for (const idxKey of idxKeys) {
                    if (idxKey >= range.startKey && idxKey < range.endKey) {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    /**
     * Remove `txId` from every remaining transaction's `inConflicts` and `outConflicts` sets.
     * @param {number} txId
     * @private
     */
    _detachTxFromNeighbors(txId) {
        for (const other of this.activeSxacts.values()) {
            other.inConflicts.delete(txId);
            other.outConflicts.delete(txId);
        }
        for (const other of this.committedSxacts.values()) {
            other.inConflicts.delete(txId);
            other.outConflicts.delete(txId);
        }
    }

    /**
     * Prune committed `SERIALIZABLE` transactions that finished at or before every active
     * `SERIALIZABLE` transaction's snapshot (or all committed entries when none are active).
     * @private
     */
    _pruneCommitted() {
        if (this.committedSxacts.size === 0) {
            return;
        }
        if (this.activeSxacts.size === 0) {
            this.committedSxacts.clear();
            return;
        }

        let minActiveReadTs = Infinity;
        for (const active of this.activeSxacts.values()) {
            if (active.readTs < minActiveReadTs) {
                minActiveReadTs = active.readTs;
            }
        }

        const toPrune = [];
        for (const [txId, committed] of this.committedSxacts.entries()) {
            if (committed.commitTs <= minActiveReadTs) {
                toPrune.push(txId);
            }
        }

        for (const txId of toPrune) {
            const pruned = this.committedSxacts.get(txId);
            if (pruned) {
                // Preserve sticky conflict summary flags on surviving neighbors so read-only
                // dangerous-structure Criterion (c) still detects cycles after pruning.
                for (const inId of pruned.inConflicts) {
                    const inTx = this.committedSxacts.get(inId) || this.activeSxacts.get(inId);
                    if (inTx) {
                        inTx.hasCommittedOutConflict = true;
                    }
                }
                for (const outId of pruned.outConflicts) {
                    const outTx = this.committedSxacts.get(outId) || this.activeSxacts.get(outId);
                    if (outTx) {
                        outTx.hasCommittedInConflict = true;
                    }
                }
            }
            this.committedSxacts.delete(txId);
            this._detachTxFromNeighbors(txId);
        }
    }
}
