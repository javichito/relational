---- Table Statistics ----

--- row count increases on INSERT (auto-commit)
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
SHOW TABLE STATS t1;
--- returns:
3
--- with columns:
row_count

--- row count decreases on DELETE
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
DELETE FROM t1 WHERE id = 2;
SHOW TABLE STATS t1;
--- returns:
2
--- with columns:
row_count

--- UPDATE does not affect row count
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10), (2, 20);
UPDATE t1 SET val = 99 WHERE id = 1;
SHOW TABLE STATS t1;
--- returns:
2
--- with columns:
row_count

--- multi-row INSERT adds correct count
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5);
SHOW TABLE STATS t1;
--- returns:
5
--- with columns:
row_count

--- transactional INSERT counted only after COMMIT
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
BEGIN;
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
COMMIT;
SHOW TABLE STATS t1;
--- returns:
2
--- with columns:
row_count

--- rolled-back INSERT does not count
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10);
BEGIN;
INSERT INTO t1 VALUES (2, 20);
ROLLBACK;
SHOW TABLE STATS t1;
--- returns:
1
--- with columns:
row_count

--- transactional DELETE counted only after COMMIT
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
BEGIN;
DELETE FROM t1 WHERE id = 1;
DELETE FROM t1 WHERE id = 2;
COMMIT;
SHOW TABLE STATS t1;
--- returns:
1
--- with columns:
row_count

--- ANALYZE recalculates the true row count
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
ANALYZE t1;
SHOW TABLE STATS t1;
--- returns:
3
--- with columns:
row_count
