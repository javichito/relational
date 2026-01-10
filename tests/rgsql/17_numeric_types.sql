---- NUMERIC/DECIMAL Type Support: Precision and Edge Cases ----

---- Arbitrary Precision Literals ----

--- can handle very large decimal
SELECT 999999999999999999.123456789;
--- returns:
999999999999999999.123456789

--- can handle very small decimal
SELECT 0.000000000000000001;
--- returns:
0.000000000000000001


---- Arithmetic Precision ----

--- large number arithmetic preserves precision
SELECT 123456789012345678.9 + 0.1;
--- returns:
123456789012345679

--- small number arithmetic preserves precision
SELECT 0.0000000001 * 10;
--- returns:
0.000000001

--- exact division result
SELECT 1.0 / 3.0;
--- returns:
0.33333333333333333333


---- Storage Precision and Round-trip ----

--- precision preserved after INSERT and SELECT
CREATE TABLE t1(val NUMERIC);
INSERT INTO t1 VALUES(123456789.123456789);
SELECT val FROM t1;
--- returns:
123456789.123456789

--- small precision preserved after storage
CREATE TABLE t1(val NUMERIC);
INSERT INTO t1 VALUES(0.000000000000000001);
SELECT val FROM t1;
--- returns:
0.000000000000000001


---- Negative Values in Storage ----

--- can store and retrieve negative decimals
CREATE TABLE t1(val NUMERIC);
INSERT INTO t1 VALUES(-987654321.123456789);
SELECT val FROM t1;
--- returns:
-987654321.123456789
