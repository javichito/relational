CREATE TABLE t1 (id INT PRIMARY KEY, a INT);
CREATE TABLE t2 (id INT PRIMARY KEY, b INT);

INSERT INTO t1 (id, a) VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t2 (id, b) VALUES (1, 100), (2, 20), (4, 400);

-- Test 1: Simple pushdown to left table
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE t1.a = 20;

-- Test 2: Simple pushdown to right table
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE t2.b = 20;

-- Test 3: Split AND predicates
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE t1.a = 10 AND t2.b = 100;

-- Test 4: Merge adjacent filters (this happens if we have multiple WHERE conditions that get pushed down to the same side)
-- e.g. WHERE t1.a > 5 AND t1.a < 25
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE t1.a > 5 AND t1.a < 25 AND t2.b > 0;

-- Test 5: Filter that requires both tables (cannot be pushed down)
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id WHERE t1.a + t2.b = 30;

-- Clean up
DROP TABLE t1;
DROP TABLE t2;
