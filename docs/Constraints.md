# Constraints

This document describes the constraint types supported by the database.

## PRIMARY KEY

A primary key constraint uniquely identifies each row in a table and enables direct O(1) lookups.

### Syntax

```sql
CREATE TABLE table_name (
    column_name data_type PRIMARY KEY,
    ...
);
```

### Supported Data Types

Primary keys can only be defined on the following column types:

| Type | Description |
|------|-------------|
| `INTEGER` / `INT` | 4-byte signed integer |
| `SMALLINT` | 2-byte signed integer |
| `BIGINT` | 8-byte signed integer |
| `TEXT` | Variable-length string (max 255 bytes as PK) |
| `VARCHAR(n)` | Variable-length string with limit (max 255 bytes as PK) |
| `CHAR(n)` | Fixed-length string (max 255 bytes as PK) |

### Behavior

- **Uniqueness**: Duplicate primary key values are rejected
- **NOT NULL**: Primary key columns cannot contain NULL values
- **Single column**: Only one column can be designated as the primary key
- **Max length**: Primary key values are limited to 255 bytes

### Examples

```sql
-- Integer primary key
CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO users VALUES (1, 'Alice');
SELECT * FROM users WHERE id = 1;  -- Direct lookup

-- Text primary key
CREATE TABLE countries (code TEXT PRIMARY KEY, name TEXT);
INSERT INTO countries VALUES ('US', 'United States');
```

### Errors

```sql
-- Duplicate key
INSERT INTO users VALUES (1, 'Alice');
INSERT INTO users VALUES (1, 'Bob');    -- Error: Duplicate key value

-- NULL in primary key
INSERT INTO users VALUES (NULL, 'Alice');  -- Error: NULL not allowed

-- Unsupported type
CREATE TABLE t (val BOOLEAN PRIMARY KEY);  -- Error: Invalid PK type
```

## NOT NULL

NOT NULL constraints prevent NULL values from being stored in a column.

### Syntax

```sql
CREATE TABLE table_name (
    column_name data_type NOT NULL,
    ...
);
```

### Behavior

- **INSERT**: Rejects rows where a NOT NULL column is NULL or missing
- **UPDATE**: Rejects updates that would set a NOT NULL column to NULL
- **Combinable**: Can be used with PRIMARY KEY: `id INTEGER PRIMARY KEY NOT NULL`

### Examples

```sql
CREATE TABLE users (id INTEGER, name TEXT NOT NULL);
INSERT INTO users VALUES (1, NULL);     -- Error: NULL not allowed
INSERT INTO users VALUES (1, 'Alice');  -- OK
UPDATE users SET name = NULL WHERE id = 1;  -- Error
```

## UNIQUE

UNIQUE constraints are enforced via UNIQUE indexes. See [Indexes.md](Indexes.md) for full documentation.

```sql
CREATE UNIQUE INDEX idx_email ON users (email);
```

## Future Constraints

The following constraints are planned for future releases:

- **FOREIGN KEY**: Referential integrity between tables (see [Issue #44](https://github.com/javichito/relational/issues/44))
- **CHECK**: Custom validation expressions (see [Issue #45](https://github.com/javichito/relational/issues/45))
- **Composite PRIMARY KEY**: Multi-column primary keys (see [Issue #41](https://github.com/javichito/relational/issues/41))
