---- Histogram Statistics ----

--- ANALYZE on a table with an index produces column stats
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
CREATE INDEX idx_hist1 ON t1 (val);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, 50);
ANALYZE t1;
SHOW COLUMN STATS t1;
--- returns:
'val', 0, 5, '[10,20,30,40,50]'
--- with columns:
column_name, null_frac, n_distinct, histogram_bounds

--- ANALYZE with NULLs computes correct null fraction
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
CREATE INDEX idx_hist2 ON t1 (val);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, NULL);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, NULL);
INSERT INTO t1 VALUES (5, 50);
ANALYZE t1;
SHOW COLUMN STATS t1;
--- returns:
'val', 0.4, 3, '[10,30,50]'
--- with columns:
column_name, null_frac, n_distinct, histogram_bounds

--- ANALYZE on VARCHAR column produces string histogram
CREATE TABLE t1 (id INT PRIMARY KEY, name VARCHAR(50));
CREATE INDEX idx_hist3 ON t1 (name);
INSERT INTO t1 VALUES (1, 'alice');
INSERT INTO t1 VALUES (2, 'bob');
INSERT INTO t1 VALUES (3, 'carol');
INSERT INTO t1 VALUES (4, 'dave');
INSERT INTO t1 VALUES (5, 'eve');
ANALYZE t1;
SHOW COLUMN STATS t1;
--- returns:
'name', 0, 5, '["alice","bob","carol","dave","eve"]'
--- with columns:
column_name, null_frac, n_distinct, histogram_bounds

--- ANALYZE on skewed data produces equi-depth histogram reflecting skew
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
CREATE INDEX idx_hist4 ON t1 (val);
INSERT INTO t1 VALUES (1, 1);
INSERT INTO t1 VALUES (2, 1);
INSERT INTO t1 VALUES (3, 1);
INSERT INTO t1 VALUES (4, 1);
INSERT INTO t1 VALUES (5, 1);
INSERT INTO t1 VALUES (6, 1);
INSERT INTO t1 VALUES (7, 1);
INSERT INTO t1 VALUES (8, 1);
INSERT INTO t1 VALUES (9, 100);
INSERT INTO t1 VALUES (10, 200);
ANALYZE t1;
SHOW COLUMN STATS t1;
--- returns:
'val', 0, 3, '[1,100,200]'
--- with columns:
column_name, null_frac, n_distinct, histogram_bounds

--- ANALYZE on table WITHOUT indexes only updates row count
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
ANALYZE t1;
SHOW TABLE STATS t1;
--- returns:
2
--- with columns:
row_count

--- ANALYZE row count correction still works
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30);
ANALYZE t1;
SHOW TABLE STATS t1;
--- returns:
3
--- with columns:
row_count

--- SHOW COLUMN STATS on table with no ANALYZE returns empty result
CREATE TABLE t1 (id INT PRIMARY KEY, val INT);
CREATE INDEX idx_hist5 ON t1 (val);
INSERT INTO t1 VALUES (1, 10);
SHOW COLUMN STATS t1;
--- returns:
--- with columns:
column_name, null_frac, n_distinct, histogram_bounds
