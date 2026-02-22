---- Index Scan Selection ----

--- equality predicate uses IndexScan when index exists
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, name TEXT, category TEXT);
INSERT INTO t1 VALUES (1, 'Laptop', 'Electronics');
INSERT INTO t1 VALUES (2, 'Phone', 'Electronics');
INSERT INTO t1 VALUES (3, 'Desk', 'Furniture');
INSERT INTO t1 VALUES (4, 'Chair', 'Furniture');
INSERT INTO t1 VALUES (5, 'Tablet', 'Electronics');
CREATE INDEX idx_cat ON t1 (category);
EXPLAIN SELECT name FROM t1 WHERE category = 'Electronics';
--- returns rows containing:
IndexScan
idx_cat

--- no index falls back to SeqScan
DROP INDEX IF EXISTS idx_cat;
DROP TABLE IF EXISTS t2;
CREATE TABLE t2 (id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO t2 VALUES (1, 'a');
EXPLAIN SELECT val FROM t2 WHERE val = 'a';
--- returns rows containing:
SeqScan
Filter

--- index scan returns correct results for equality
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, name TEXT, category TEXT);
INSERT INTO t1 VALUES (1, 'Laptop', 'Electronics');
INSERT INTO t1 VALUES (2, 'Phone', 'Electronics');
INSERT INTO t1 VALUES (3, 'Desk', 'Furniture');
INSERT INTO t1 VALUES (4, 'Chair', 'Furniture');
INSERT INTO t1 VALUES (5, 'Tablet', 'Electronics');
CREATE INDEX idx_cat ON t1 (category);
SELECT name FROM t1 WHERE category = 'Furniture' ORDER BY name;
--- returns in order:
'Chair'
'Desk'

--- range predicate uses IndexScan
DROP INDEX IF EXISTS idx_cat;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, price INTEGER);
INSERT INTO t1 VALUES (1, 100);
INSERT INTO t1 VALUES (2, 200);
INSERT INTO t1 VALUES (3, 300);
INSERT INTO t1 VALUES (4, 400);
CREATE INDEX idx_price ON t1 (price);
EXPLAIN SELECT id FROM t1 WHERE price > 200;
--- returns rows containing:
IndexScan
idx_price

--- range scan returns correct results
DROP INDEX IF EXISTS idx_price;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, price INTEGER);
INSERT INTO t1 VALUES (1, 100);
INSERT INTO t1 VALUES (2, 200);
INSERT INTO t1 VALUES (3, 300);
INSERT INTO t1 VALUES (4, 400);
CREATE INDEX idx_price ON t1 (price);
SELECT id FROM t1 WHERE price > 200 ORDER BY id;
--- returns in order:
3
4

--- composite index prefix match
DROP INDEX IF EXISTS idx_price;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
INSERT INTO t1 VALUES (1, 'x', 'y', 'z');
INSERT INTO t1 VALUES (2, 'x', 'y', 'w');
INSERT INTO t1 VALUES (3, 'x', 'n', 'z');
INSERT INTO t1 VALUES (4, 'p', 'y', 'z');
CREATE INDEX idx_abc ON t1 (a, b, c);
EXPLAIN SELECT id FROM t1 WHERE a = 'x' AND b = 'y';
--- returns rows containing:
IndexScan
idx_abc

--- composite index prefix match returns correct results
DROP INDEX IF EXISTS idx_abc;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
INSERT INTO t1 VALUES (1, 'x', 'y', 'z');
INSERT INTO t1 VALUES (2, 'x', 'y', 'w');
INSERT INTO t1 VALUES (3, 'x', 'n', 'z');
INSERT INTO t1 VALUES (4, 'p', 'y', 'z');
CREATE INDEX idx_abc ON t1 (a, b, c);
SELECT id FROM t1 WHERE a = 'x' AND b = 'y' ORDER BY id;
--- returns in order:
1
2

--- partial prefix match uses index for leading column only
DROP INDEX IF EXISTS idx_abc;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t1 VALUES (1, 'x', 'y');
INSERT INTO t1 VALUES (2, 'x', 'n');
INSERT INTO t1 VALUES (3, 'p', 'y');
CREATE INDEX idx_ab ON t1 (a, b);
EXPLAIN SELECT id FROM t1 WHERE a = 'x';
--- returns rows containing:
IndexScan
idx_ab

--- non-prefix column cannot use index
DROP INDEX IF EXISTS idx_ab;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t1 VALUES (1, 'x', 'y');
CREATE INDEX idx_ab ON t1 (a, b);
EXPLAIN SELECT id FROM t1 WHERE b = 'y';
--- returns rows containing:
SeqScan
Filter

--- UNIQUE index preferred for equality lookup
DROP INDEX IF EXISTS idx_ab;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, email TEXT, name TEXT);
INSERT INTO t1 VALUES (1, 'alice@test.com', 'Alice');
CREATE INDEX idx_email_reg ON t1 (email);
CREATE UNIQUE INDEX idx_email_uniq ON t1 (email);
EXPLAIN SELECT name FROM t1 WHERE email = 'alice@test.com';
--- returns rows containing:
idx_email_uniq

--- OR across columns falls back to SeqScan
DROP INDEX IF EXISTS idx_email_reg;
DROP INDEX IF EXISTS idx_email_uniq;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t1 VALUES (1, 'x', 'y');
CREATE INDEX idx_a ON t1 (a);
CREATE INDEX idx_b ON t1 (b);
EXPLAIN SELECT id FROM t1 WHERE a = 'x' OR b = 'y';
--- returns rows containing:
SeqScan

--- results with and without index are identical
DROP INDEX IF EXISTS idx_a;
DROP INDEX IF EXISTS idx_b;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (id INTEGER PRIMARY KEY, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 20);
SELECT id FROM t1 WHERE val = 20 ORDER BY id;
--- returns in order:
2
4

--- now with index, same result
CREATE INDEX idx_val ON t1 (val);
SELECT id FROM t1 WHERE val = 20 ORDER BY id;
--- returns in order:
2
4
