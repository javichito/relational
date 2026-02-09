# Secondary Indexes

This document describes secondary indexes in the database.

## Overview

Secondary indexes provide efficient lookups on non-primary-key columns. They are maintained automatically during INSERT, UPDATE, and DELETE operations.

## CREATE INDEX

```sql
-- Basic index
CREATE INDEX index_name ON table_name (column_name);

-- Composite index (multiple columns)
CREATE INDEX index_name ON table_name (col1, col2);

-- Covering index with INCLUDE columns
CREATE INDEX index_name ON table_name (column) INCLUDE (other_col);

-- Unique index (enforces uniqueness)
CREATE UNIQUE INDEX index_name ON table_name (column);
```

## DROP INDEX

```sql
DROP INDEX index_name;
DROP INDEX IF EXISTS index_name;
```

## UNIQUE Indexes

UNIQUE indexes enforce that no two rows can have the same value(s) in the indexed column(s).

### Behavior

- **Uniqueness enforced on INSERT and UPDATE**
- **NULL values**: Multiple rows can have NULL (PostgreSQL behavior)
- **Composite UNIQUE**: The combination of columns must be unique, not each column individually

### Examples

```sql
-- Single column UNIQUE
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);
CREATE UNIQUE INDEX idx_email ON users (email);
INSERT INTO users VALUES (1, 'alice@test.com');
INSERT INTO users VALUES (2, 'alice@test.com');  -- Error: Duplicate key

-- Composite UNIQUE
CREATE TABLE people (id INTEGER PRIMARY KEY, first_name TEXT, last_name TEXT);
CREATE UNIQUE INDEX idx_name ON people (first_name, last_name);
INSERT INTO people VALUES (1, 'John', 'Doe');
INSERT INTO people VALUES (2, 'John', 'Smith');  -- OK: different combination
INSERT INTO people VALUES (3, 'John', 'Doe');    -- Error: duplicate combination

-- NULL handling
CREATE TABLE contacts (id INTEGER PRIMARY KEY, phone TEXT);
CREATE UNIQUE INDEX idx_phone ON contacts (phone);
INSERT INTO contacts VALUES (1, NULL);
INSERT INTO contacts VALUES (2, NULL);  -- OK: NULLs are not considered equal
```

## Index Scans

Indexes are automatically used for equality queries:

```sql
CREATE INDEX idx_category ON products (category);
SELECT * FROM products WHERE category = 'Electronics';  -- Uses index
```

## Transactional Behavior

Indexes are maintained atomically with the primary data:

- In transactions (BEGIN/COMMIT): Changes buffered until COMMIT
- In auto-commit mode: Changes applied as batched writes for efficiency

## Limitations

- Range scans (`<`, `>`, `BETWEEN`) not yet optimized via indexes
- No partial indexes
- No expression indexes
