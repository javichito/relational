---- EXPLAIN ----

--- EXPLAIN SELECT returns a plan with SeqScan
DROP TABLE IF EXISTS explain_t1;
CREATE TABLE explain_t1(id INTEGER, name TEXT);
EXPLAIN SELECT id, name FROM explain_t1;
--- returns in order:
'Project'
'  SeqScan [explain_t1 AS explain_t1]'
--- with columns:
QUERY PLAN

--- EXPLAIN SELECT with WHERE returns plan with Filter
EXPLAIN SELECT id FROM explain_t1 WHERE id > 5;
--- returns in order:
'Project'
'  Filter'
'    SeqScan [explain_t1 AS explain_t1]'
--- with columns:
QUERY PLAN

--- EXPLAIN SELECT with ORDER BY returns plan with Sort
EXPLAIN SELECT id FROM explain_t1 ORDER BY id;
--- returns in order:
'Sort'
'  Project'
'    SeqScan [explain_t1 AS explain_t1]'
--- with columns:
QUERY PLAN

--- EXPLAIN SELECT with LIMIT returns plan with Limit
EXPLAIN SELECT id FROM explain_t1 LIMIT 10;
--- returns in order:
'Limit'
'  Project'
'    SeqScan [explain_t1 AS explain_t1]'
--- with columns:
QUERY PLAN

--- EXPLAIN does not execute the query (table stays empty after EXPLAIN)
EXPLAIN SELECT id FROM explain_t1;
SELECT id FROM explain_t1;
--- returns no rows

---- EXPLAIN with JOIN ----

--- EXPLAIN SELECT with JOIN returns plan with NestedLoopJoin
DROP TABLE IF EXISTS explain_t2;
CREATE TABLE explain_t2(id INTEGER, value INTEGER);
EXPLAIN SELECT explain_t1.id, explain_t2.value FROM explain_t1 JOIN explain_t2 ON explain_t1.id = explain_t2.id;
--- returns in order:
'Project'
'  NestedLoopJoin (INNER)'
'    SeqScan [explain_t1 AS explain_t1]'
'    SeqScan [explain_t2 AS explain_t2]'
--- with columns:
QUERY PLAN

---- EXPLAIN ANALYZE ----

--- EXPLAIN ANALYZE returns plan with actual row counts
INSERT INTO explain_t1 VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol');
EXPLAIN ANALYZE SELECT id, name FROM explain_t1;
--- returns rows containing:
actual rows=3
SeqScan
Project

--- EXPLAIN ANALYZE with WHERE shows filtered row count
EXPLAIN ANALYZE SELECT id FROM explain_t1 WHERE id > 1;
--- returns rows containing:
actual rows=2
Filter
SeqScan

---- Cleanup ----

--- Cleanup test tables
DROP TABLE IF EXISTS explain_t1;
DROP TABLE IF EXISTS explain_t2;
--- returns status ok
