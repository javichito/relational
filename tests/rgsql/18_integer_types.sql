---- Integer Types: SMALLINT, INT, BIGINT ----

--- can create table with SMALLINT column
CREATE TABLE t1(val SMALLINT);
--- returns status ok

--- can create table with INT column
CREATE TABLE t1(val INT);
--- returns status ok

--- can create table with BIGINT column
CREATE TABLE t1(val BIGINT);
--- returns status ok

--- INTEGER boundary: max value 2147483647
CREATE TABLE t1(val INTEGER);
INSERT INTO t1 VALUES(2147483647);
SELECT val FROM t1;
--- returns:
2147483647

--- INTEGER boundary: min value -2147483648
CREATE TABLE t1(val INTEGER);
INSERT INTO t1 VALUES(-2147483648);
SELECT val FROM t1;
--- returns:
-2147483648

--- INTEGER overflow: value too large
CREATE TABLE t1(val INTEGER);
INSERT INTO t1 VALUES(2147483648);
--- returns error:
validation_error

--- INTEGER overflow: value too small
CREATE TABLE t1(val INTEGER);
INSERT INTO t1 VALUES(-2147483649);
--- returns error:
validation_error

--- can insert and select from SMALLINT column
CREATE TABLE t1(val SMALLINT);
INSERT INTO t1 VALUES(100);
SELECT val FROM t1;
--- returns:
100

--- can insert and select from INT column  
CREATE TABLE t1(val INT);
INSERT INTO t1 VALUES(1000000);
SELECT val FROM t1;
--- returns:
1000000

--- can insert and select from BIGINT column
CREATE TABLE t1(val BIGINT);
INSERT INTO t1 VALUES(9007199254740991);
SELECT val FROM t1;
--- returns:
9007199254740991

--- BIGINT boundary: max value (9223372036854775807)
CREATE TABLE t1(val BIGINT);
INSERT INTO t1 VALUES(9223372036854775807);
SELECT val FROM t1;
--- returns:
9223372036854775807

--- BIGINT boundary: min value (-9223372036854775808)
CREATE TABLE t1(val BIGINT);
INSERT INTO t1 VALUES(-9223372036854775808);
SELECT val FROM t1;
--- returns:
-9223372036854775808

--- BIGINT overflow: value too large
CREATE TABLE t1(val BIGINT);
INSERT INTO t1 VALUES(9223372036854775808);
--- returns error:
validation_error

--- BIGINT overflow: value too small
CREATE TABLE t1(val BIGINT);
INSERT INTO t1 VALUES(-9223372036854775809);
--- returns error:
validation_error

--- SMALLINT boundary: max value 32767
CREATE TABLE t1(val SMALLINT);
INSERT INTO t1 VALUES(32767);
SELECT val FROM t1;
--- returns:
32767

--- SMALLINT boundary: min value -32768
CREATE TABLE t1(val SMALLINT);
INSERT INTO t1 VALUES(-32768);
SELECT val FROM t1;
--- returns:
-32768

--- SMALLINT overflow: value too large
CREATE TABLE t1(val SMALLINT);
INSERT INTO t1 VALUES(32768);
--- returns error:
validation_error

--- SMALLINT overflow: value too small
CREATE TABLE t1(val SMALLINT);
INSERT INTO t1 VALUES(-32769);
--- returns error:
validation_error

--- can do arithmetic with SMALLINT values
CREATE TABLE t1(val SMALLINT);
INSERT INTO t1 VALUES(100);
SELECT val + 50 FROM t1;
--- returns:
150

--- can update SMALLINT column
CREATE TABLE t1(val SMALLINT);
INSERT INTO t1 VALUES(100);
UPDATE t1 SET val = 200;
SELECT val FROM t1;
--- returns:
200

--- UPDATE SMALLINT overflow produces error
CREATE TABLE t1(val SMALLINT);
INSERT INTO t1 VALUES(100);
UPDATE t1 SET val = 50000;
--- returns error:
validation_error

--- can insert NULL into integer type columns
CREATE TABLE t1(a SMALLINT, b INT, c BIGINT);
INSERT INTO t1 VALUES(NULL, NULL, NULL);
SELECT a, b, c FROM t1;
--- returns:
NULL, NULL, NULL

--- can mix integer types in table
CREATE TABLE t1(a SMALLINT, b INT, c BIGINT);
INSERT INTO t1 VALUES(100, 1000000, 9007199254740991);
SELECT a, b, c FROM t1;
--- returns:
100, 1000000, 9007199254740991
