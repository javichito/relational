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