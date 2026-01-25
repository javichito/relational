---- Primary Key Constraints ----

--- can create table with primary key
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
--- returns status ok

--- can insert into table with primary key
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice');
SELECT * FROM t1;
--- returns:
1, 'Alice'
--- with columns:
id, name

--- can lookup by primary key value
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES (42, 'Bob');
SELECT name FROM t1 WHERE id = 42;
--- returns:
'Bob'

--- rejects duplicate primary key values
CREATE TABLE t1(id INTEGER PRIMARY KEY);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (1);
--- returns error:
validation_error

--- rejects duplicate PKs in multi-row INSERT
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice'), (1, 'Bob');
--- returns error:
validation_error

--- allows NULL in non-PK columns
CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO t1 VALUES (1, NULL);
SELECT * FROM t1;
--- returns:
1, NULL

--- tables without PK still work with internal auto-generated keys
CREATE TABLE t1(message TEXT);
INSERT INTO t1 VALUES ('hello');
INSERT INTO t1 VALUES ('world');
SELECT message FROM t1;
--- returns:
'hello'
'world'

--- rejects NULL in primary key column
CREATE TABLE t1(id INTEGER PRIMARY KEY);
INSERT INTO t1 VALUES (NULL);
--- returns error:
validation_error

--- primary key works with text type
CREATE TABLE t1(code TEXT PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES ('US', 'United States');
INSERT INTO t1 VALUES ('UK', 'United Kingdom');
SELECT * FROM t1;
--- returns:
'UK', 'United Kingdom'
'US', 'United States'

--- rejects multiple primary keys in create table
CREATE TABLE t1(a INTEGER PRIMARY KEY, b INTEGER PRIMARY KEY);
--- returns error:
parsing_error

--- rejects unsupported type as primary key
CREATE TABLE t1(active BOOLEAN PRIMARY KEY);
--- returns error:
parsing_error

---- Security: Delimiter and Length Tests ----

--- primary key with colon character works safely
CREATE TABLE t1(id TEXT PRIMARY KEY, data TEXT);
INSERT INTO t1 VALUES ('key:with:colons', 'value');
SELECT data FROM t1;
--- returns:
'value'

--- primary key with special characters works safely
CREATE TABLE t1(id TEXT PRIMARY KEY, data TEXT);
INSERT INTO t1 VALUES ('a/b/../c', 'path-like');
SELECT data FROM t1;
--- returns:
'path-like'

--- integer PKs maintain correct ordering for range scans
CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO t1 VALUES (10, 'ten');
INSERT INTO t1 VALUES (2, 'two');
INSERT INTO t1 VALUES (1, 'one');
INSERT INTO t1 VALUES (100, 'hundred');
SELECT val FROM t1 ORDER BY id;
--- returns:
'one'
'two'
'ten'
'hundred'

--- negative integer PKs order correctly
CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO t1 VALUES (-5, 'neg five');
INSERT INTO t1 VALUES (0, 'zero');
INSERT INTO t1 VALUES (5, 'five');
INSERT INTO t1 VALUES (-100, 'neg hundred');
SELECT val FROM t1 ORDER BY id;
--- returns:
'neg hundred'
'neg five'
'zero'
'five'

---- Primary Key Updates ----

--- can update PK value successfully
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice');
UPDATE t1 SET id = 2 WHERE id = 1;
SELECT * FROM t1;
--- returns:
2, 'Alice'
--- with columns:
id, name

--- PK update rejects duplicate new value
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
UPDATE t1 SET id = 2 WHERE id = 1;
--- returns error:
validation_error

--- PK update rejects NULL
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice');
UPDATE t1 SET id = NULL WHERE id = 1;
--- returns error:
validation_error

--- batch UPDATE to same PK value is rejected
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
UPDATE t1 SET id = 99;
--- returns error:
validation_error

---- Transaction-Time PK Validation ----

--- duplicate PK within same transaction is rejected immediately
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
BEGIN;
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (1, 'Bob');
--- returns error:
validation_error

--- transaction INSERT conflicts with existing data
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice');
BEGIN;
INSERT INTO t1 VALUES (1, 'Conflict');
--- returns error:
validation_error

--- transaction commits successfully with unique PKs
CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);
BEGIN;
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
COMMIT;
SELECT * FROM t1 ORDER BY id;
--- returns:
1, 'Alice'
2, 'Bob'
--- with columns:
id, name

---- NOT NULL Constraints ----

--- can create table with NOT NULL column
CREATE TABLE t1(id INTEGER, name TEXT NOT NULL);
--- returns status ok

--- rejects NULL on INSERT for NOT NULL column
CREATE TABLE t1(id INTEGER, name TEXT NOT NULL);
INSERT INTO t1 VALUES (1, NULL);
--- returns error:
validation_error

--- rejects NULL on UPDATE for NOT NULL column
CREATE TABLE t1(id INTEGER, name TEXT NOT NULL);
INSERT INTO t1 VALUES (1, 'Alice');
UPDATE t1 SET name = NULL WHERE id = 1;
--- returns error:
validation_error

--- allows NULL in non-constrained columns
CREATE TABLE t1(id INTEGER, name TEXT NOT NULL, bio TEXT);
INSERT INTO t1 VALUES (1, 'Alice', NULL);
SELECT * FROM t1;
--- returns:
1, 'Alice', NULL

--- NOT NULL with PRIMARY KEY combination works
CREATE TABLE t1(id INTEGER PRIMARY KEY NOT NULL, name TEXT NOT NULL);
INSERT INTO t1 VALUES (1, 'Alice');
SELECT * FROM t1;
--- returns:
1, 'Alice'
--- with columns:
id, name

--- NOT NULL before PRIMARY KEY ordering works
CREATE TABLE t1(id INTEGER NOT NULL PRIMARY KEY, name TEXT);
INSERT INTO t1 VALUES (1, 'Test');
SELECT * FROM t1;
--- returns:
1, 'Test'
--- with columns:
id, name

--- multiple NOT NULL columns work
CREATE TABLE t1(id INTEGER NOT NULL, name TEXT NOT NULL, email TEXT NOT NULL);
INSERT INTO t1 VALUES (1, 'Alice', 'alice@example.com');
SELECT * FROM t1;
--- returns:
1, 'Alice', 'alice@example.com'

--- NOT NULL with DEFAULT on UPDATE still rejects NULL
CREATE TABLE t1(id INTEGER, name TEXT NOT NULL);
INSERT INTO t1 VALUES (1, 'Alice');
UPDATE t1 SET name = DEFAULT WHERE id = 1;
--- returns error:
validation_error

--- rejects INSERT with missing NOT NULL column value
CREATE TABLE t1(a INTEGER, b TEXT NOT NULL);
INSERT INTO t1 VALUES (1);
--- returns error:
validation_error

--- rejects duplicate NOT NULL constraint
CREATE TABLE t1(id INTEGER NOT NULL NOT NULL);
--- returns error:
parsing_error
