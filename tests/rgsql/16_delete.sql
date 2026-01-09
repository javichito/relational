---- Delete ----

--- can delete a single row with WHERE clause
CREATE TABLE t1 (id INTEGER, name STRING, age INTEGER);
INSERT INTO t1 VALUES (1, 'Alice', 30);
INSERT INTO t1 VALUES (2, 'Bob', 25);
INSERT INTO t1 VALUES (3, 'Charlie', 35);
DELETE FROM t1 WHERE id = 2;
SELECT id, name, age FROM t1 ORDER BY id ASC;
--- returns:
1, 'Alice', 30
3, 'Charlie', 35
--- with columns:
id, name, age

--- can delete multiple rows with WHERE clause
CREATE TABLE t1 (id INTEGER, name STRING, age INTEGER);
INSERT INTO t1 VALUES (1, 'Alice', 30);
INSERT INTO t1 VALUES (2, 'Bob', 25);
INSERT INTO t1 VALUES (3, 'Charlie', 35);
INSERT INTO t1 VALUES (4, 'Diana', 28);
DELETE FROM t1 WHERE age < 30;
SELECT id, name, age FROM t1 ORDER BY id ASC;
--- returns:
1, 'Alice', 30
3, 'Charlie', 35
--- with columns:
id, name, age

--- can delete all rows without WHERE clause
CREATE TABLE t1 (id INTEGER, name STRING);
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
DELETE FROM t1;
SELECT id, name FROM t1;
--- returns no rows
--- with columns:
id, name

--- can delete with expression in WHERE clause
CREATE TABLE t1 (id INTEGER, value INTEGER);
INSERT INTO t1 VALUES (1, 100);
INSERT INTO t1 VALUES (2, 200);
INSERT INTO t1 VALUES (3, 150);
DELETE FROM t1 WHERE (value > 100) AND (value < 200);
SELECT id, value FROM t1 ORDER BY id ASC;
--- returns:
1, 100
2, 200
--- with columns:
id, value

--- can delete with USING clause for cross-table join
CREATE TABLE t1 (id INTEGER, name STRING, status INTEGER);
INSERT INTO t1 VALUES (1, 'Alice', 1);
INSERT INTO t1 VALUES (2, 'Bob', 2);
INSERT INTO t1 VALUES (3, 'Charlie', 1);
CREATE TABLE t2 (status_id INTEGER, should_delete INTEGER);
INSERT INTO t2 VALUES (1, 1);
INSERT INTO t2 VALUES (2, 0);
DELETE FROM t1 USING t2 WHERE (t1.status = t2.status_id) AND (t2.should_delete = 1);
SELECT id, name FROM t1 ORDER BY id ASC;
--- returns:
2, 'Bob'
--- with columns:
id, name

--- can use RETURNING clause
CREATE TABLE t1 (id INTEGER, name STRING);
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
DELETE FROM t1 WHERE id = 1 RETURNING id, name;
--- returns:
1, 'Alice'
--- with columns:
id, name

--- can use RETURNING with expressions and aliases
CREATE TABLE t1 (id INTEGER, value INTEGER);
INSERT INTO t1 VALUES (1, 100);
INSERT INTO t1 VALUES (2, 200);
DELETE FROM t1 WHERE id = 2 RETURNING id, value * 2 AS doubled_value;
--- returns:
2, 400
--- with columns:
id, doubled_value

--- returns no rows when delete matches nothing
CREATE TABLE t1 (id INTEGER, name STRING);
INSERT INTO t1 VALUES (1, 'Alice');
DELETE FROM t1 WHERE id = 999;
SELECT id, name FROM t1;
--- returns:
1, 'Alice'
--- with columns:
id, name

--- can delete within a transaction
CREATE TABLE t1 (id INTEGER, name STRING);
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
BEGIN;
DELETE FROM t1 WHERE id = 1;
COMMIT;
SELECT id, name FROM t1;
--- returns:
2, 'Bob'
--- with columns:
id, name

--- can rollback delete within a transaction
CREATE TABLE t1 (id INTEGER, name STRING);
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
BEGIN;
DELETE FROM t1 WHERE id = 1;
ROLLBACK;
SELECT id, name FROM t1 ORDER BY id ASC;
--- returns:
1, 'Alice'
2, 'Bob'
--- with columns:
id, name

--- deleting multiple rows with RETURNING returns all deleted rows
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
DELETE FROM t1 WHERE val < 25 RETURNING id, val;
--- returns:
1, 10
2, 20
--- with columns:
id, val

--- error when deleting from non-existent table
DELETE FROM nonexistent_table WHERE id = 1;
--- returns error:
validation_error

--- error when using non-existent table in USING clause
CREATE TABLE t1 (id INTEGER, name STRING);
INSERT INTO t1 VALUES (1, 'Alice');
DELETE FROM t1 USING nonexistent_table WHERE t1.id = nonexistent_table.id;
--- returns error:
validation_error
