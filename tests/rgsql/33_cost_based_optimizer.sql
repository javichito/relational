---- Cost-Based Optimizer ----

--- IndexScan preferred when ANALYZE stats show high selectivity
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
CREATE INDEX idx_cbo1 ON t1 (val);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, 50);
INSERT INTO t1 VALUES (6, 60);
INSERT INTO t1 VALUES (7, 70);
INSERT INTO t1 VALUES (8, 80);
INSERT INTO t1 VALUES (9, 90);
INSERT INTO t1 VALUES (10, 100);
ANALYZE t1;
EXPLAIN SELECT id FROM t1 WHERE val = 50;
--- returns rows containing:
IndexScan
idx_cbo1
cost=

--- IndexScan returns correct results with cost-based selection
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
CREATE INDEX idx_cbo2 ON t1 (val);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, 50);
ANALYZE t1;
SELECT id FROM t1 WHERE val = 30;
--- returns:
3

--- SeqScan preferred for non-indexed column
CREATE TABLE t1 (id INT PRIMARY KEY, val INT, other INT);
CREATE INDEX idx_cbo3 ON t1 (val);
INSERT INTO t1 VALUES (1, 10, 100);
INSERT INTO t1 VALUES (2, 20, 200);
INSERT INTO t1 VALUES (3, 30, 300);
ANALYZE t1;
EXPLAIN SELECT id FROM t1 WHERE other = 100;
--- returns rows containing:
SeqScan
Filter

--- EXPLAIN shows cost= on all plan nodes
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10);
EXPLAIN SELECT id FROM t1;
--- returns rows containing:
cost=

--- Multiple indexes: cost-based picks applicable index
CREATE TABLE t1 (id INT PRIMARY KEY, val INT, category INT);
CREATE INDEX idx_cbo4 ON t1 (val);
CREATE INDEX idx_cbo5 ON t1 (category);
INSERT INTO t1 VALUES (1, 10, 1);
INSERT INTO t1 VALUES (2, 20, 1);
INSERT INTO t1 VALUES (3, 30, 2);
INSERT INTO t1 VALUES (4, 40, 2);
INSERT INTO t1 VALUES (5, 50, 3);
ANALYZE t1;
EXPLAIN SELECT id FROM t1 WHERE val = 30;
--- returns rows containing:
IndexScan
idx_cbo4

--- Correct results unchanged after cost-based optimization
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
CREATE INDEX idx_cbo6 ON t1 (val);
INSERT INTO t1 VALUES (1, 100);
INSERT INTO t1 VALUES (2, 200);
INSERT INTO t1 VALUES (3, 300);
INSERT INTO t1 VALUES (4, 200);
ANALYZE t1;
SELECT id FROM t1 WHERE val = 200 ORDER BY id;
--- returns in order:
2
4

--- Range predicate uses IndexScan with cost-based selection
CREATE TABLE t1 (id INT PRIMARY KEY, price INT);
CREATE INDEX idx_cbo7 ON t1 (price);
INSERT INTO t1 VALUES (1, 100);
INSERT INTO t1 VALUES (2, 200);
INSERT INTO t1 VALUES (3, 300);
INSERT INTO t1 VALUES (4, 400);
INSERT INTO t1 VALUES (5, 500);
ANALYZE t1;
EXPLAIN SELECT id FROM t1 WHERE price > 300;
--- returns rows containing:
IndexScan
idx_cbo7
