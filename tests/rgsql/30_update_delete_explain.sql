---- EXPLAIN tests for UPDATE and DELETE ----

--- Test 1: EXPLAIN UPDATE SeqScan
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
EXPLAIN UPDATE t1 SET val = 100 WHERE val = 20;
--- returns in order:
'Update [t1]'
'  Filter'
'    SeqScan [t1]'

--- Test 2: EXPLAIN DELETE SeqScan
CREATE TABLE t2 (id INT PRIMARY KEY, val INT);
INSERT INTO t2 VALUES (1, 10), (2, 20), (3, 30);
EXPLAIN DELETE FROM t2 WHERE val = 20;
--- returns in order:
'Delete [t2]'
'  Filter'
'    SeqScan [t2]'

--- Test 3: EXPLAIN UPDATE IndexScan
CREATE TABLE t3 (id INT, val INT);
CREATE INDEX idx_t3_id ON t3 (id);
INSERT INTO t3 VALUES (1, 10), (2, 20), (3, 30);
EXPLAIN UPDATE t3 SET val = 100 WHERE id = 2;
--- returns in order:
'Update [t3]'
'  IndexScan [t3 USE INDEX idx_t3_id (id)]'

--- Test 4: EXPLAIN DELETE IndexScan
CREATE TABLE t4 (id INT, val INT);
CREATE INDEX idx_t4_id ON t4 (id);
INSERT INTO t4 VALUES (1, 10), (2, 20), (3, 30);
EXPLAIN DELETE FROM t4 WHERE id = 2;
--- returns in order:
'Delete [t4]'
'  IndexScan [t4 USE INDEX idx_t4_id (id)]'

--- Test 5: EXPLAIN UPDATE with RETURNING
CREATE TABLE t5 (id INT, val INT);
CREATE INDEX idx_t5_id ON t5 (id);
INSERT INTO t5 VALUES (1, 10), (2, 20), (3, 30);
EXPLAIN UPDATE t5 SET val = 100 WHERE id = 2 RETURNING *;
--- returns in order:
'Update [t5]'
'  IndexScan [t5 USE INDEX idx_t5_id (id)]'
