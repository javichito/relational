---- EXPLAIN ----

--- EXPLAIN SELECT returns a plan with SeqScan
CREATE TABLE t1(id INTEGER, name TEXT);
EXPLAIN SELECT id, name FROM t1;
--- returns in order:
'Project (cost=0.00)'
'  SeqScan [t1] (cost=0.00)'

--- EXPLAIN SELECT with WHERE returns plan with Filter
CREATE TABLE t1(id INTEGER, name TEXT);
EXPLAIN SELECT id FROM t1 WHERE id > 5;
--- returns in order:
'Project (cost=0.00)'
'  Filter (cost=0.00)'
'    SeqScan [t1] (cost=0.00)'

--- EXPLAIN SELECT with ORDER BY returns plan with Sort
CREATE TABLE t1(id INTEGER, name TEXT);
EXPLAIN SELECT id FROM t1 ORDER BY id;
--- returns in order:
'Sort (cost=0.00)'
'  Project (cost=0.00)'
'    SeqScan [t1] (cost=0.00)'

--- EXPLAIN SELECT with LIMIT returns plan with Limit
CREATE TABLE t1(id INTEGER, name TEXT);
EXPLAIN SELECT id FROM t1 LIMIT 10;
--- returns in order:
'Limit (cost=0.00)'
'  Project (cost=0.00)'
'    SeqScan [t1] (cost=0.00)'

--- EXPLAIN does not execute the query (table stays empty after EXPLAIN)
CREATE TABLE t1(id INTEGER, name TEXT);
EXPLAIN SELECT id FROM t1;
SELECT id FROM t1;
--- returns no rows

---- EXPLAIN with JOIN ----

--- EXPLAIN SELECT with JOIN returns plan with NestedLoopJoin
CREATE TABLE t1(id INTEGER, name TEXT);
CREATE TABLE t2(id INTEGER, value INTEGER);
EXPLAIN SELECT t1.id, t2.value FROM t1 JOIN t2 ON t1.id = t2.id;
--- returns in order:
'Project (cost=0.00)'
'  NestedLoopJoin (INNER) (cost=0.00)'
'    SeqScan [t1] (cost=0.00)'
'    SeqScan [t2] (cost=0.00)'

---- EXPLAIN ANALYZE ----

--- EXPLAIN ANALYZE returns plan with actual row counts
CREATE TABLE t1(id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol');
EXPLAIN ANALYZE SELECT id, name FROM t1;
--- returns rows containing:
actual rows=3
SeqScan
Project

--- EXPLAIN ANALYZE with WHERE shows filtered row count
CREATE TABLE t1(id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol');
EXPLAIN ANALYZE SELECT id FROM t1 WHERE id > 1;
--- returns rows containing:
actual rows=2
Filter
SeqScan
