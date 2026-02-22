---- Predicate Pushdown Tests ----

--- Test 1: Simple pushdown to left table (EXPLAIN)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE t1.a = 20;
--- returns rows containing:
    Filter
      SeqScan [t1]

--- Test 1.1: Simple pushdown to left table (Data)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE t1.a = 20;
--- returns in order:
2, 20, 2, 20

--- Test 2: Simple pushdown to right table (EXPLAIN)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE t2.b = 20;
--- returns rows containing:
    Filter
      SeqScan [t2]

--- Test 2.1: Simple pushdown to right table (Data)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE t2.b = 20;
--- returns in order:
2, 20, 2, 20

--- Test 3: Split AND predicates (EXPLAIN)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE (t1.a = 10) AND (t2.b = 100);
--- returns rows containing:
    Filter
      SeqScan [t1]
    Filter
      SeqScan [t2]

--- Test 3.1: Split AND predicates (Data)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE (t1.a = 10) AND (t2.b = 100);
--- returns in order:
1, 10, 1, 100

--- Test 4: Merge adjacent filters (EXPLAIN)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE (t1.a > 5) AND (t1.a < 25) AND (t2.b > 0);
--- returns rows containing:
    Filter
      SeqScan [t1]
    Filter
      SeqScan [t2]

--- Test 4.1: Merge adjacent filters (Data)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE (t1.a > 5) AND (t1.a < 25) AND (t2.b > 0);
--- returns in order:
1, 10, 1, 100
2, 20, 2, 20

--- Test 5: Filter that requires both tables cannot be pushed down (EXPLAIN)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE (t1.a + t2.b) = 40;
--- returns rows containing:
  Filter
    NestedLoopJoin (INNER)

--- Test 5.1: Filter that requires both tables cannot be pushed down (Data)
CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 VALUES (1, 100), (2, 20), (4, 400);
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE (t1.a + t2.b) = 40;
--- returns in order:
2, 20, 2, 20
