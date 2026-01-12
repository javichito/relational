---- Numeric Comparisons: Cross-type equality and ordering ----

--- Integer Cross-Type Equality
CREATE TABLE t1(a SMALLINT, b INT, c BIGINT);
INSERT INTO t1 VALUES(100, 100, 100);
SELECT a = b, b = c, a = c FROM t1;
--- returns:
TRUE, TRUE, TRUE

--- Integer vs Float Equality
CREATE TABLE t1(i INT, f REAL, d DOUBLE PRECISION);
INSERT INTO t1 VALUES(10, 10.0, 10.0);
SELECT i = f, f = d, i = d FROM t1;
--- returns:
TRUE, TRUE, TRUE

--- BigInt vs Float Equality (strict check)
CREATE TABLE t1(b BIGINT, f REAL);
INSERT INTO t1 VALUES(9007199254740992, 9007199254740992.0);
SELECT b = f FROM t1;
--- returns:
TRUE

--- BigInt vs Float Ordering (100n < 100.5)
CREATE TABLE t1(b BIGINT, f REAL);
INSERT INTO t1 VALUES(100, 100.5);
SELECT b < f FROM t1;
--- returns:
TRUE

--- BigInt vs Float Ordering (100n > 99.5)
CREATE TABLE t1(b BIGINT, f REAL);
INSERT INTO t1 VALUES(100, 99.5);
SELECT b > f FROM t1 WHERE f < 100;
--- returns:
TRUE

--- DECIMAL vs REAL equality
--- Note: DECIMAL is handled by Decimal.js, REAL is native float
CREATE TABLE t1(dec DECIMAL, r REAL);
INSERT INTO t1 VALUES(10.5, 10.5);
SELECT dec = r FROM t1;
--- returns:
TRUE

--- DECIMAL vs BIGINT equality
CREATE TABLE t1(dec DECIMAL, b BIGINT);
INSERT INTO t1 VALUES(100, 100);
SELECT dec = b FROM t1;
--- returns:
TRUE


