---- EXPLAIN ----

--- EXPLAIN SELECT returns a plan with SeqScan
DROP TABLE IF EXISTS t1;
CREATE TABLE t1(id INTEGER, name TEXT);
EXPLAIN SELECT id, name FROM t1;
--- returns in order:
'Project'
'  SeqScan [t1 AS t1]'

--- EXPLAIN SELECT with WHERE returns plan with Filter
EXPLAIN SELECT id FROM t1 WHERE id > 5;
--- returns in order:
'Project'
'  Filter'
'    SeqScan [t1 AS t1]'

--- EXPLAIN SELECT with ORDER BY returns plan with Sort
EXPLAIN SELECT id FROM t1 ORDER BY id;
--- returns in order:
'Sort'
'  Project'
'    SeqScan [t1 AS t1]'

--- EXPLAIN SELECT with LIMIT returns plan with Limit
EXPLAIN SELECT id FROM t1 LIMIT 10;
--- returns in order:
'Limit'
'  Project'
'    SeqScan [t1 AS t1]'

--- EXPLAIN does not execute the query (table stays empty after EXPLAIN)
EXPLAIN SELECT id FROM t1;
SELECT id FROM t1;
--- returns no rows

---- EXPLAIN with JOIN ----

--- EXPLAIN SELECT with JOIN returns plan with NestedLoopJoin
DROP TABLE IF EXISTS t2;
CREATE TABLE t2(id INTEGER, value INTEGER);
EXPLAIN SELECT t1.id, t2.value FROM t1 JOIN t2 ON t1.id = t2.id;
--- returns in order:
'Project'
'  NestedLoopJoin (INNER)'
'    SeqScan [t1 AS t1]'
'    SeqScan [t2 AS t2]'

---- EXPLAIN ANALYZE ----

--- EXPLAIN ANALYZE returns plan with actual row counts
INSERT INTO t1 VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol');
EXPLAIN ANALYZE SELECT id, name FROM t1;
--- returns rows containing:
actual rows=3
SeqScan
Project

--- EXPLAIN ANALYZE with WHERE shows filtered row count
EXPLAIN ANALYZE SELECT id FROM t1 WHERE id > 1;
--- returns rows containing:
actual rows=2
Filter
SeqScan
