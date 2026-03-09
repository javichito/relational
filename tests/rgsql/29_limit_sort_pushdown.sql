---- Limit Pushdown and Sort Elimination Tests ----

--- Test 1: Limit + Offset pushdown on SeqScan
CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, 50);
EXPLAIN SELECT * FROM t1 LIMIT 2 OFFSET 1;
--- returns in order:
'Limit (cost=5.08)'
'  Project (cost=5.06)'
'    SeqScan [t1] (cost=5.05)'

--- Test 1.1: Limit + Offset pushdown on SeqScan (Data)
CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, 50);
SELECT * FROM t1 LIMIT 2 OFFSET 1;
--- returns in order:
2, 20
3, 30

--- Test 2: Limit pushdown on IndexScan
CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER);
CREATE INDEX idx_t1_v_2 ON t1(v);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, 50);
EXPLAIN SELECT * FROM t1 WHERE v >= 20 LIMIT 2;
--- returns in order:
'Limit (cost=2.52)'
'  Project (cost=2.52)'
'    Filter (cost=2.51)'
'      IndexScan [t1 USE INDEX idx_t1_v_2 (v)] (cost=2.50)'

--- Test 2.1: Limit pushdown on IndexScan (Data)
CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER);
CREATE INDEX idx_t1_v_21 ON t1(v);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, 50);
SELECT * FROM t1 WHERE v >= 20 LIMIT 2;
--- returns rows containing:
20
30

--- Test 3: Sort elimination on IndexScan (ascending)
CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER);
CREATE INDEX idx_t1_v_3 ON t1(v);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, 50);
EXPLAIN SELECT * FROM t1 WHERE v > 10 ORDER BY v ASC;
--- returns in order:
'Project (cost=2.52)'
'  Filter (cost=2.51)'
'    IndexScan [t1 USE INDEX idx_t1_v_3 (v)] (cost=2.50)'

--- Test 3.1: Sort elimination on IndexScan (ascending) (Data)
CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER);
CREATE INDEX idx_t1_v_31 ON t1(v);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, 50);
SELECT * FROM t1 WHERE v > 10 ORDER BY v ASC;
--- returns in order:
2, 20
3, 30
4, 40
5, 50
