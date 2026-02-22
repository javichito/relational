---- Index Scan Selection ----

--- equality predicate uses IndexScan when index exists
CREATE TABLE t1 (id INTEGER PRIMARY KEY, name TEXT, category TEXT);
INSERT INTO t1 VALUES (1, 'Laptop', 'Electronics');
INSERT INTO t1 VALUES (2, 'Phone', 'Electronics');
INSERT INTO t1 VALUES (3, 'Desk', 'Furniture');
INSERT INTO t1 VALUES (4, 'Chair', 'Furniture');
INSERT INTO t1 VALUES (5, 'Tablet', 'Electronics');
CREATE INDEX idx_cat1 ON t1 (category);
EXPLAIN SELECT name FROM t1 WHERE category = 'Electronics';
--- returns rows containing:
IndexScan
idx_cat1

--- no index falls back to SeqScan
DROP INDEX IF EXISTS idx_cat1;
CREATE TABLE t2 (id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO t2 VALUES (1, 'a');
EXPLAIN SELECT val FROM t2 WHERE val = 'a';
--- returns rows containing:
SeqScan
Filter

--- index scan returns correct results for equality
CREATE TABLE t3 (id INTEGER PRIMARY KEY, name TEXT, category TEXT);
INSERT INTO t3 VALUES (1, 'Laptop', 'Electronics');
INSERT INTO t3 VALUES (2, 'Phone', 'Electronics');
INSERT INTO t3 VALUES (3, 'Desk', 'Furniture');
INSERT INTO t3 VALUES (4, 'Chair', 'Furniture');
INSERT INTO t3 VALUES (5, 'Tablet', 'Electronics');
CREATE INDEX idx_cat2 ON t3 (category);
SELECT name FROM t3 WHERE category = 'Furniture' ORDER BY name;
--- returns in order:
'Chair'
'Desk'

--- range predicate uses IndexScan
DROP INDEX IF EXISTS idx_cat2;
CREATE TABLE t4 (id INTEGER PRIMARY KEY, price INTEGER);
INSERT INTO t4 VALUES (1, 100);
INSERT INTO t4 VALUES (2, 200);
INSERT INTO t4 VALUES (3, 300);
INSERT INTO t4 VALUES (4, 400);
CREATE INDEX idx_price1 ON t4 (price);
EXPLAIN SELECT id FROM t4 WHERE price > 200;
--- returns rows containing:
Filter
IndexScan

--- range scan returns correct results
DROP INDEX IF EXISTS idx_price1;
CREATE TABLE t5 (id INTEGER PRIMARY KEY, price INTEGER);
INSERT INTO t5 VALUES (1, 100);
INSERT INTO t5 VALUES (2, 200);
INSERT INTO t5 VALUES (3, 300);
INSERT INTO t5 VALUES (4, 400);
CREATE INDEX idx_price2 ON t5 (price);
SELECT id FROM t5 WHERE price > 200 ORDER BY id;
--- returns in order:
3
4

--- composite index prefix match
DROP INDEX IF EXISTS idx_price2;
CREATE TABLE t6 (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
INSERT INTO t6 VALUES (1, 'x', 'y', 'z');
INSERT INTO t6 VALUES (2, 'x', 'y', 'w');
INSERT INTO t6 VALUES (3, 'x', 'n', 'z');
INSERT INTO t6 VALUES (4, 'p', 'y', 'z');
CREATE INDEX idx_abc1 ON t6 (a, b, c);
EXPLAIN SELECT id FROM t6 WHERE (a = 'x') AND (b = 'y');
--- returns rows containing:
IndexScan
idx_abc1

--- composite index prefix match returns correct results
DROP INDEX IF EXISTS idx_abc1;
CREATE TABLE t7 (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
INSERT INTO t7 VALUES (1, 'x', 'y', 'z');
INSERT INTO t7 VALUES (2, 'x', 'y', 'w');
INSERT INTO t7 VALUES (3, 'x', 'n', 'z');
INSERT INTO t7 VALUES (4, 'p', 'y', 'z');
CREATE INDEX idx_abc2 ON t7 (a, b, c);
SELECT id FROM t7 WHERE (a = 'x') AND (b = 'y') ORDER BY id;
--- returns in order:
1
2

--- partial prefix match uses index for leading column only
DROP INDEX IF EXISTS idx_abc2;
CREATE TABLE t8 (id INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t8 VALUES (1, 'x', 'y');
INSERT INTO t8 VALUES (2, 'x', 'n');
INSERT INTO t8 VALUES (3, 'p', 'y');
CREATE INDEX idx_ab1 ON t8 (a, b);
EXPLAIN SELECT id FROM t8 WHERE a = 'x';
--- returns rows containing:
IndexScan
idx_ab1

--- non-prefix column cannot use index
DROP INDEX IF EXISTS idx_ab1;
CREATE TABLE t9 (id INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t9 VALUES (1, 'x', 'y');
CREATE INDEX idx_ab2 ON t9 (a, b);
EXPLAIN SELECT id FROM t9 WHERE b = 'y';
--- returns rows containing:
SeqScan
Filter

--- UNIQUE index preferred for equality lookup
DROP INDEX IF EXISTS idx_ab2;
CREATE TABLE t10 (id INTEGER PRIMARY KEY, email TEXT, name TEXT);
INSERT INTO t10 VALUES (1, 'alice@test.com', 'Alice');
CREATE INDEX idx_email_reg ON t10 (email);
CREATE UNIQUE INDEX idx_email_uniq ON t10 (email);
EXPLAIN SELECT name FROM t10 WHERE email = 'alice@test.com';
--- returns rows containing:
idx_email_uniq

--- OR across columns falls back to SeqScan
DROP INDEX IF EXISTS idx_email_reg;
DROP INDEX IF EXISTS idx_email_uniq;
CREATE TABLE t11 (id INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t11 VALUES (1, 'x', 'y');
CREATE INDEX idx_a ON t11 (a);
CREATE INDEX idx_b ON t11 (b);
EXPLAIN SELECT id FROM t11 WHERE (a = 'x') OR (b = 'y');
--- returns rows containing:
SeqScan

--- results with and without index are identical
DROP INDEX IF EXISTS idx_a;
DROP INDEX IF EXISTS idx_b;
CREATE TABLE t12 (id INTEGER PRIMARY KEY, val INTEGER);
INSERT INTO t12 VALUES (1, 10);
INSERT INTO t12 VALUES (2, 20);
INSERT INTO t12 VALUES (3, 30);
INSERT INTO t12 VALUES (4, 20);
SELECT id FROM t12 WHERE val = 20 ORDER BY id;
--- returns in order:
2
4

--- now with index, same result
CREATE INDEX idx_val ON t12 (val);
SELECT id FROM t12 WHERE val = 20 ORDER BY id;
--- returns in order:
2
4
