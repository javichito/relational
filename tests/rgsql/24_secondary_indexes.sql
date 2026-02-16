---- Secondary Indexes ----

--- can create and drop indexes
CREATE TABLE t1 (id INTEGER PRIMARY KEY, name TEXT, email TEXT, dept TEXT);
INSERT INTO t1 VALUES (1, 'Alice', 'alice@test.com', 'Eng');
INSERT INTO t1 VALUES (2, 'Bob', 'bob@test.com', 'Sales');
INSERT INTO t1 VALUES (3, 'Carol', 'carol@test.com', 'Eng');
CREATE INDEX idx_name ON t1 (name);
CREATE INDEX idx_email ON t1 (email);
CREATE INDEX idx_dept ON t1 (dept) INCLUDE (name);
CREATE INDEX idx_name_dept ON t1 (name, dept);
CREATE UNIQUE INDEX idx_unique_email ON t1 (email);
DROP INDEX idx_name;
DROP INDEX IF EXISTS idx_nonexistent;
DROP INDEX idx_email;
DROP INDEX idx_dept;
DROP INDEX idx_name_dept;
DROP INDEX idx_unique_email;
DROP TABLE t1;
--- returns status ok

--- index maintained on insert
CREATE TABLE t1 (id INTEGER PRIMARY KEY, customer TEXT, amount INTEGER);
CREATE INDEX idx_customer ON t1 (customer);
BEGIN;
INSERT INTO t1 VALUES (1, 'Alice', 100);
INSERT INTO t1 VALUES (2, 'Bob', 200);
COMMIT;
SELECT customer FROM t1 WHERE customer = 'Alice';
--- returns:
'Alice'

--- index maintained on update
CREATE TABLE t1 (id INTEGER PRIMARY KEY, status TEXT);
CREATE INDEX idx_status ON t1 (status);
INSERT INTO t1 VALUES (1, 'pending');
BEGIN;
UPDATE t1 SET status = 'delivered' WHERE id = 1;
COMMIT;
SELECT status FROM t1;
--- returns:
'delivered'

--- index maintained on delete
CREATE TABLE t1 (id INTEGER PRIMARY KEY, name TEXT);
CREATE INDEX idx_name ON t1 (name);
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
BEGIN;
DELETE FROM t1 WHERE id = 1;
COMMIT;
SELECT name FROM t1;
--- returns:
'Bob'

--- index scan for equality query
CREATE TABLE t1 (id INTEGER PRIMARY KEY, name TEXT, category TEXT, price INTEGER);
INSERT INTO t1 VALUES (1, 'Laptop', 'Electronics', 1000);
INSERT INTO t1 VALUES (2, 'Phone', 'Electronics', 500);
INSERT INTO t1 VALUES (3, 'Desk', 'Furniture', 300);
INSERT INTO t1 VALUES (4, 'Chair', 'Furniture', 150);
INSERT INTO t1 VALUES (5, 'Tablet', 'Electronics', 400);
CREATE INDEX idx_category ON t1 (category);
SELECT name FROM t1 WHERE category = 'Electronics';
--- returns:
'Laptop'
'Phone'
'Tablet'
--- with columns:
name

--- unique index rejects duplicate insert
DROP INDEX IF EXISTS idx_category;
DROP TABLE IF EXISTS t1;
CREATE TABLE t2 (id INTEGER PRIMARY KEY, email TEXT);
CREATE UNIQUE INDEX idx_email2 ON t2 (email);
INSERT INTO t2 VALUES (1, 'alice@test.com');
INSERT INTO t2 VALUES (2, 'alice@test.com');
--- returns error:
validation_error

--- unique index rejects duplicate update
DROP INDEX IF EXISTS idx_email2;
DROP TABLE IF EXISTS t2;
CREATE TABLE t3 (id INTEGER PRIMARY KEY, email TEXT);
CREATE UNIQUE INDEX idx_email3 ON t3 (email);
INSERT INTO t3 VALUES (1, 'alice@test.com');
INSERT INTO t3 VALUES (2, 'bob@test.com');
UPDATE t3 SET email = 'alice@test.com' WHERE id = 2;
--- returns error:
validation_error

--- unique index allows update to same value
DROP INDEX IF EXISTS idx_email3;
DROP TABLE IF EXISTS t3;
CREATE TABLE t4 (id INTEGER PRIMARY KEY, email TEXT);
CREATE UNIQUE INDEX idx_email4 ON t4 (email);
INSERT INTO t4 VALUES (1, 'alice@test.com');
UPDATE t4 SET email = 'alice@test.com' WHERE id = 1;
--- returns status ok

--- auto-commit insert maintains index
DROP INDEX IF EXISTS idx_email4;
DROP TABLE IF EXISTS t4;
CREATE TABLE t5 (id INTEGER PRIMARY KEY, name TEXT);
CREATE INDEX idx_name5 ON t5 (name);
INSERT INTO t5 VALUES (1, 'Alice');
INSERT INTO t5 VALUES (2, 'Bob');
SELECT name FROM t5 WHERE name = 'Alice';
--- returns:
'Alice'

--- auto-commit update maintains index
DROP INDEX IF EXISTS idx_name5;
DROP TABLE IF EXISTS t5;
CREATE TABLE t6 (id INTEGER PRIMARY KEY, status TEXT);
CREATE INDEX idx_status6 ON t6 (status);
INSERT INTO t6 VALUES (1, 'pending');
UPDATE t6 SET status = 'done' WHERE id = 1;
SELECT status FROM t6 WHERE status = 'done';
--- returns:
'done'

--- auto-commit delete maintains index
DROP INDEX IF EXISTS idx_status6;
DROP TABLE IF EXISTS t6;
CREATE TABLE t7 (id INTEGER PRIMARY KEY, tag TEXT);
CREATE INDEX idx_tag7 ON t7 (tag);
INSERT INTO t7 VALUES (1, 'alpha');
INSERT INTO t7 VALUES (2, 'beta');
DELETE FROM t7 WHERE id = 1;
SELECT tag FROM t7 WHERE tag = 'alpha';
--- returns:

--- NULL values in indexed column
DROP INDEX IF EXISTS idx_tag7;
DROP TABLE IF EXISTS t7;
CREATE TABLE t8 (id INTEGER PRIMARY KEY, code TEXT);
CREATE INDEX idx_code8 ON t8 (code);
INSERT INTO t8 VALUES (1, 'ABC');
INSERT INTO t8 VALUES (2, NULL);
INSERT INTO t8 VALUES (3, 'DEF');
SELECT id FROM t8 WHERE code = 'ABC';
--- returns:
1

--- UNIQUE index allows multiple NULLs
DROP INDEX IF EXISTS idx_code8;
DROP TABLE IF EXISTS t8;
CREATE TABLE t9 (id INTEGER PRIMARY KEY, email TEXT);
CREATE UNIQUE INDEX idx_email9 ON t9 (email);
INSERT INTO t9 VALUES (1, NULL);
INSERT INTO t9 VALUES (2, NULL);
SELECT id FROM t9;
--- returns:
1
2

--- composite UNIQUE index rejects duplicate combination
DROP INDEX IF EXISTS idx_email9;
DROP TABLE IF EXISTS t9;
CREATE TABLE t10 (id INTEGER PRIMARY KEY, first_name TEXT, last_name TEXT);
CREATE UNIQUE INDEX idx_name10 ON t10 (first_name, last_name);
INSERT INTO t10 VALUES (1, 'John', 'Doe');
INSERT INTO t10 VALUES (2, 'John', 'Smith');
INSERT INTO t10 VALUES (3, 'John', 'Doe');
--- returns error:
validation_error

--- composite UNIQUE index allows same first column different second
DROP INDEX IF EXISTS idx_name10;
DROP TABLE IF EXISTS t10;
CREATE TABLE t11 (id INTEGER PRIMARY KEY, first_name TEXT, last_name TEXT);
CREATE UNIQUE INDEX idx_name11 ON t11 (first_name, last_name);
INSERT INTO t11 VALUES (1, 'John', 'Doe');
INSERT INTO t11 VALUES (2, 'John', 'Smith');
INSERT INTO t11 VALUES (3, 'Jane', 'Doe');
SELECT first_name, last_name FROM t11;
--- returns:
'Jane', 'Doe'
'John', 'Doe'
'John', 'Smith'