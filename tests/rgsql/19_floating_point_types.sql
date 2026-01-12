---- Floating-Point Types: REAL and DOUBLE PRECISION ----

--- can create table with REAL column
CREATE TABLE t1(val REAL);
--- returns status ok

--- can create table with DOUBLE PRECISION column
CREATE TABLE t1(val DOUBLE PRECISION);
--- returns status ok

--- REAL boundary: large positive value within range
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(3.4e38);
--- returns status ok

--- REAL boundary: large negative value within range
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(-3.4e38);
--- returns status ok

--- REAL overflow: value too large
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(3.5e38);
--- returns error:
validation_error

--- REAL overflow: value too small
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(-3.5e38);
--- returns error:
validation_error

--- REAL rejects Infinity (1e400)
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(1e400);
--- returns error:
validation_error

--- DOUBLE PRECISION rejects Infinity (1e400)
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(1e400);
--- returns error:
validation_error

--- REAL precision: coerced to 32-bit (loses precision beyond ~7 digits)
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(1.23456789);
SELECT val FROM t1;
--- returns:
1.2345678806304932

--- can insert and select from DOUBLE PRECISION column
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(3.14159265358979);
SELECT val FROM t1;
--- returns:
3.14159265358979

--- DOUBLE PRECISION boundary: large positive value
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(1.79e308);
--- returns status ok

--- DOUBLE PRECISION boundary: large negative value
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(-1.79e308);
--- returns status ok

--- DOUBLE PRECISION overflow: value too large (becomes Infinity)
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(1.8e308);
--- returns error:
validation_error

--- DOUBLE PRECISION precision: very small number
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(5e-324);
SELECT val FROM t1;
--- returns:
5e-324

--- can insert integer into REAL column
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(42);
SELECT val FROM t1;
--- returns:
42

--- can insert integer into DOUBLE PRECISION column
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(42);
SELECT val FROM t1;
--- returns:
42

--- can insert negative float into REAL column
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(-123.456);
SELECT val FROM t1;
--- returns:
-123.45600128173828

--- can insert NULL into floating-point columns
CREATE TABLE t1(a REAL, b DOUBLE PRECISION);
INSERT INTO t1 VALUES(NULL, NULL);
SELECT a, b FROM t1;
--- returns:
NULL, NULL

--- can do arithmetic with REAL values
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(10.5);
SELECT val * 2 FROM t1;
--- returns:
21

--- can do arithmetic with DOUBLE PRECISION values
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(10.5);
SELECT val + 0.5 FROM t1;
--- returns:
11

--- can update REAL column
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(1.0);
UPDATE t1 SET val = 2.5;
SELECT val FROM t1;
--- returns:
2.5

--- can update DOUBLE PRECISION column
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(1.0);
UPDATE t1 SET val = 999.999;
SELECT val FROM t1;
--- returns:
999.999

--- can mix integer and floating-point types in table
CREATE TABLE t1(id INTEGER, price REAL, amount DOUBLE PRECISION);
INSERT INTO t1 VALUES(1, 19.99, 100.001);
SELECT id, price, amount FROM t1;
--- returns:
1, 19.989999771118164, 100.001

--- scientific notation values work with REAL
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES(0.000001);
SELECT val FROM t1;
--- returns:
9.999999974752427e-7

--- very small values work with DOUBLE PRECISION
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(0.00000000000001);
SELECT val FROM t1;
--- returns:
0.00000000000001

--- rejects string values in REAL column
CREATE TABLE t1(val REAL);
INSERT INTO t1 VALUES('not a number');
--- returns error:
validation_error

--- rejects boolean values in DOUBLE PRECISION column
CREATE TABLE t1(val DOUBLE PRECISION);
INSERT INTO t1 VALUES(TRUE);
--- returns error:
validation_error
