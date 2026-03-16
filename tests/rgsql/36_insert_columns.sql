---- INSERT with explicit column lists ----

--- inserts columns in declared order
CREATE TABLE t1 (id INTEGER, name VARCHAR(50), age INTEGER);
INSERT INTO t1 (id, name, age) VALUES (1, 'Alice', 30);
SELECT id, name, age FROM t1;
--- returns:
1, 'Alice', 30
--- with columns:
id, name, age

--- inserts columns out of order
CREATE TABLE t1 (id INTEGER, name VARCHAR(50), age INTEGER);
INSERT INTO t1 (age, name, id) VALUES (25, 'Bob', 2);
SELECT id, name, age FROM t1;
--- returns:
2, 'Bob', 25
--- with columns:
id, name, age

--- partial column insert fills missing columns with NULL
CREATE TABLE t1 (id INTEGER, name VARCHAR(50), age INTEGER);
INSERT INTO t1 (id, name) VALUES (3, 'Charlie');
SELECT id, name, age FROM t1;
--- returns:
3, 'Charlie', NULL
--- with columns:
id, name, age

--- value count mismatch with explicit columns raises error
CREATE TABLE t1 (id INTEGER, name VARCHAR(50), age INTEGER);
INSERT INTO t1 (id, name) VALUES (4, 'Dave', 99);
--- returns error:
validation_error

--- unknown column raises error
CREATE TABLE t1 (id INTEGER, name VARCHAR(50), age INTEGER);
INSERT INTO t1 (id, nonexistent) VALUES (5, 'x');
--- returns error:
validation_error

--- duplicate column raises error
CREATE TABLE t1 (id INTEGER, name VARCHAR(50), age INTEGER);
INSERT INTO t1 (id, id) VALUES (6, 7);
--- returns error:
validation_error

--- column list works with out of order columns on a different schema
CREATE TABLE t1 (a INTEGER, b VARCHAR(50), c INTEGER);
INSERT INTO t1 (c, a, b) VALUES (100, 1, 'test');
SELECT a, b, c FROM t1;
--- returns:
1, 'test', 100
--- with columns:
a, b, c
