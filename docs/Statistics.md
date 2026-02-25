# Table Statistics

This document describes table statistics and how they are used by the query planner.

## Overview

The database maintains per-table row counts to help the query optimizer make informed plan selections. For example, knowing a table has 10 rows vs 10 million rows can determine whether a sequential scan or an index scan is more efficient.

> **Important:** Statistics are best-effort estimates, not exact counts. They may be slightly out of date between checkpoints. The query optimizer is designed to work well with approximate values — being off by a small margin does not affect plan correctness, only plan optimality.

## Viewing Statistics

```sql
SHOW TABLE STATS table_name;
```

Returns a single row with the current row count estimate:

```
 row_count
-----------
      1500
```

## How Counts Are Maintained

Row counts are updated in memory as DML operations execute:

| Operation | Effect |
|---|---|
| `INSERT` | Count increases by the number of inserted rows |
| `DELETE` | Count decreases by the number of deleted rows |
| `UPDATE` | No change (same number of rows) |

In transactions, counts are updated only after a successful `COMMIT`. A `ROLLBACK` has no effect on statistics.

## Persistence

Statistics are **not** written to disk on every DML operation. Instead, they are flushed to the catalog manifest in two situations:

1. **`CHECKPOINT`** — stats are persisted alongside the LSM flush
2. **Clean shutdown** — stats are persisted before the server exits

This means that after an unclean crash (e.g., power failure), row counts will reflect the state as of the last checkpoint. The optimizer will still function correctly with slightly stale counts.

## Accuracy Guarantees

| Scenario | Accuracy |
|---|---|
| Normal operation | Exact |
| After `CHECKPOINT` + restart | Exact |
| After crash (no recent checkpoint) | Stale by ≤1 checkpoint interval |
| After `DROP TABLE` + re-`CREATE` | Reset to 0 |

## Correcting Drifted Statistics

If stats become inaccurate (e.g., after an unclean crash), use `ANALYZE` to recalculate the true row count by scanning the table:

```sql
ANALYZE table_name;
```

This performs a full table scan and resets the row count to the exact value. It is an SQL-standard command (SQL:2003) and is distinct from `EXPLAIN ANALYZE`, which runs a query and shows execution statistics.

Use `ANALYZE` when:
- The server restarted without a recent `CHECKPOINT`
- You suspect stats have drifted
- After a large bulk load or delete

## Example

```sql
CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER);

INSERT INTO orders VALUES (1, 100);
INSERT INTO orders VALUES (2, 200);
INSERT INTO orders VALUES (3, 300);

SHOW TABLE STATS orders;
-- row_count: 3

DELETE FROM orders WHERE id = 2;

SHOW TABLE STATS orders;
-- row_count: 2

UPDATE orders SET amount = 999 WHERE id = 1;

SHOW TABLE STATS orders;
-- row_count: 2  (unchanged)
```
