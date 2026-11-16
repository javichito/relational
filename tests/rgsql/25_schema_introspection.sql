---- Schema Introspection ----

--- SHOW TABLES lists created tables
CREATE TABLE t1(id INTEGER PRIMARY KEY);
SHOW TABLES;
--- returns:
'public', 't1'
--- with columns:
schema_name, table_name

--- SHOW TABLES lists multiple tables sorted
CREATE TABLE t1(id INTEGER PRIMARY KEY);
CREATE TABLE t2(id INTEGER PRIMARY KEY);
CREATE TABLE t3(id INTEGER PRIMARY KEY);
SHOW TABLES;
--- returns:
'public', 't1'
'public', 't2'
'public', 't3'
--- with columns:
schema_name, table_name

--- SHOW COLUMNS FROM a table with various column types
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT);
SHOW COLUMNS FROM t1;
--- returns:
1, 'id', 'INTEGER', 'YES', 'YES'
2, 'name', 'TEXT', 'YES', 'NO'
3, 'email', 'TEXT', 'NO', 'NO'
--- with columns:
ordinal_position, column_name, data_type, is_not_null, is_primary_key

--- SHOW COLUMNS formats VARCHAR with max length
CREATE TABLE t1(id INTEGER PRIMARY KEY, name VARCHAR(100), code CHAR(5));
SHOW COLUMNS FROM t1;
--- returns:
1, 'id', 'INTEGER', 'YES', 'YES'
2, 'name', 'VARCHAR(100)', 'NO', 'NO'
3, 'code', 'CHAR(5)', 'NO', 'NO'
--- with columns:
ordinal_position, column_name, data_type, is_not_null, is_primary_key

--- SHOW COLUMNS FROM nonexistent table returns error
SHOW COLUMNS FROM nonexistent;
--- returns error:
validation_error

--- SHOW INDEXES FROM table with no indexes
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
SHOW INDEXES FROM t1;
--- returns no rows
--- with columns:
index_name, table_name, columns, is_unique

--- SHOW INDEXES FROM table with indexes
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT);
CREATE INDEX idx_si_name ON t1(name);
CREATE UNIQUE INDEX idx_si_email ON t1(email);
SHOW INDEXES FROM t1;
--- returns:
'idx_si_email', 't1', 'email', 'YES'
'idx_si_name', 't1', 'name', 'NO'
--- with columns:
index_name, table_name, columns, is_unique

--- SHOW INDEXES FROM nonexistent table returns error
DROP INDEX IF EXISTS idx_si_name;
DROP INDEX IF EXISTS idx_si_email;
SHOW INDEXES FROM nonexistent;
--- returns error:
validation_error

--- SHOW CONSTRAINTS FROM table with only PK and NOT NULL
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT);
SHOW CONSTRAINTS FROM t1;
--- returns:
't1_name_not_null', 't1', 'NOT_NULL', 'name'
't1_pkey', 't1', 'PRIMARY_KEY', 'id'
--- with columns:
constraint_name, table_name, constraint_type, columns

--- SHOW CONSTRAINTS FROM table with UNIQUE index
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT);
CREATE UNIQUE INDEX idx_sc_email ON t1(email);
SHOW CONSTRAINTS FROM t1;
--- returns:
'idx_sc_email', 't1', 'UNIQUE', 'email'
't1_name_not_null', 't1', 'NOT_NULL', 'name'
't1_pkey', 't1', 'PRIMARY_KEY', 'id'
--- with columns:
constraint_name, table_name, constraint_type, columns

--- SHOW CONSTRAINTS FROM nonexistent table returns error
DROP INDEX IF EXISTS idx_sc_email;
SHOW CONSTRAINTS FROM nonexistent;
--- returns error:
validation_error

--- DESCRIBE table with no indexes shows NULL for indexes column
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
DESCRIBE t1;
--- returns:
'id', 'INTEGER', 'YES', 'PRIMARY_KEY', NULL
'name', 'TEXT', 'YES', 'NOT_NULL', NULL
--- with columns:
column_name, data_type, is_not_null, constraints, indexes

--- DESCRIBE shows combined column info with constraints and indexes
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT);
CREATE INDEX idx_desc_name ON t1(name);
CREATE UNIQUE INDEX idx_desc_email ON t1(email);
DESCRIBE t1;
--- returns:
'id', 'INTEGER', 'YES', 'PRIMARY_KEY', NULL
'name', 'TEXT', 'YES', 'NOT_NULL', 'idx_desc_name'
'email', 'TEXT', 'NO', 'UNIQUE', 'idx_desc_email'
--- with columns:
column_name, data_type, is_not_null, constraints, indexes

--- DESCRIBE nonexistent table returns error
DROP INDEX IF EXISTS idx_desc_name;
DROP INDEX IF EXISTS idx_desc_email;
DESCRIBE nonexistent;
--- returns error:
validation_error

--- SHOW with unrecognized GUC parameter returns validation error
SHOW INVALID;
--- returns error:
validation_error

--- SHOW COLUMNS without FROM returns parse error
SHOW COLUMNS t1;
--- returns error:
parsing_error
