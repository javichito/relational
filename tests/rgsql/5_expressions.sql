---- Mathematical operators ----

--- can add two numbers
SELECT 1 + 2;
--- returns:
3

--- can subtract a number
SELECT 4 - 2;
--- returns:
2

--- can multiply two numbers
SELECT 3 * 2;
--- returns:
6

--- can divide two numbers, truncating remainder
SELECT 10 / 3;
--- returns:
3

--- can nest multiple operators
SELECT 1 + (2 + 3);
--- returns:
6

SELECT (2 * 3) - 1;
--- returns:
5

--- can wrap operators in brackets
SELECT (1);
--- returns:
1

SELECT (1 + 2);
--- returns:
3

SELECT ((2 * 2));
--- returns:
4

--- can turn a number in brackets negative
SELECT -(2);
--- returns:
-2

--- can turn an expression in brackets negative
SELECT -(2 + 2);
--- returns:
-4


---- Logical operators ----

--- can evaluate NOT
SELECT NOT TRUE;
--- returns:
FALSE

SELECT NOT false;
--- returns:
TRUE

--- can evaluate AND
SELECT true AND TRUE;
--- returns:
TRUE

SELECT TRUE AND false;
--- returns:
FALSE

--- can evaluate OR
SELECT TRUE OR false;
--- returns:
TRUE

SELECT false OR false;
--- returns:
FALSE

--- can evaluate more complex expressions
SELECT (NOT true) OR ((true AND false) OR TRUE);
--- returns:
TRUE


---- Comparisons ----

--- can evaluate < (Less Than)
SELECT 1 < 2;
--- returns:
TRUE

SELECT 1 < 1;
--- returns:
FALSE

--- can evaluate > (Greater Than)
SELECT 2 > 1;
--- returns:
TRUE

SELECT 2 > 2;
--- returns:
FALSE

--- can evaluate <= (Less Than or Equal)
SELECT 1 <= 1;
--- returns:
TRUE

SELECT 1 <= 0;
--- returns:
FALSE

--- can evaluate >= (Greater Than or Equal)
SELECT 2 >= 2;
--- returns:
TRUE

SELECT 2 >= 3;
--- returns:
FALSE

--- treats TRUE as greater than FALSE when comparing
SELECT TRUE > false;
--- returns:
TRUE

SELECT TRUE < FALSE;
--- returns:
FALSE

SELECT false <= true;
--- returns:
TRUE

SELECT TRUE <= false;
--- returns:
FALSE

--- can evaluate = (equality) for integers
SELECT 0 = 0;
--- returns:
TRUE

SELECT 0 = 234;
--- returns:
FALSE

--- can evaluate = (equality) for booleans
SELECT true = TRUE;
--- returns:
TRUE

SELECT false = false;
--- returns:
TRUE

SELECT TRUE = false;
--- returns:
FALSE

--- can evaluate <> (inequality) for integers
SELECT 0 <> 0;
--- returns:
FALSE

SELECT 0 <> 234;
--- returns:
TRUE

--- can evaluate <> (inequality) for booleans
SELECT true <> TRUE;
--- returns:
FALSE

SELECT false <> false;
--- returns:
FALSE

SELECT TRUE <> false;
--- returns:
TRUE


---- Using expressions with tables ----

--- can use expression in select to transform values
CREATE TABLE t1(a INTEGER, b INTEGER);
INSERT INTO t1 VALUES(7, 6);
SELECT a * b FROM t1;
--- returns:
42

--- can use expressions in an INSERT to transform values
CREATE TABLE t1(a INTEGER);
INSERT INTO t1 VALUES(10 * 5);
SELECT a FROM t1;
--- returns:
50


---- Error handling expressions ----

--- errors when there are missing closing brackets
SELECT (1 * 2;
--- returns error:
parsing_error

--- errors when there are missing opening brackets
SELECT 1 * 2);
--- returns error:
parsing_error

--- errors when there are no values between binary operators
SELECT 1 * / 2;
--- returns error:
parsing_error


---- Functions ----

--- ABS function returns the absolute value
SELECT ABS(1);
--- returns:
1

SELECT ABS(-1);
--- returns:
1

--- MOD function returns the modulo (remainder) of the division
SELECT MOD(10, 3);
--- returns:
1

--- can mix expressions and functions
SELECT ABS(1 - 10);
--- returns:
9

SELECT MOD(5, 3) * 2;
--- returns:
4

--- errors when there are missing closing brackets
SELECT ABS(1;
--- returns error:
parsing_error

--- errors when there are missing opening brackets
SELECT ABS 1);
--- returns error:
parsing_error

--- errors when there are no values between operators
SELECT MOD(1 2);
--- returns error:
parsing_error

--- errors when using functions like operators
SELECT MOD 1, 2;
--- returns error:
parsing_error

--- errors when using operators like functions
SELECT *(1, 2);
--- returns error:
parsing_error


---- NUMERIC expressions ----

--- exact decimal addition returns correct value
SELECT 0.1 + 0.2;
--- returns:
0.3

--- exact decimal subtraction returns correct value
SELECT 1.0 - 0.9;
--- returns:
0.1

--- exact decimal multiplication returns correct value
SELECT 0.1 * 0.1;
--- returns:
0.01

--- exact decimal division returns correct value
SELECT 1.0 / 4.0;
--- returns:
0.25

--- exact division by fractional decimal
SELECT 1 / 0.5;
--- returns:
2

--- can negate a decimal value
SELECT -(3.14);
--- returns:
-3.14

--- mixed type arithmetic
SELECT 1 + 0.5;
--- returns:
1.5

--- mixed type comparison
SELECT 2 = 2.0;
--- returns:
TRUE

--- ABS with NUMERIC
SELECT ABS(-1.5);
--- returns:
1.5

--- MOD with NUMERIC
SELECT MOD(5.5, 2);
--- returns:
1.5


---- Operator Precedence ----

--- multiplication binds tighter than addition
SELECT 1 + 2 * 3;
--- returns:
7

--- subtraction and addition are left-associative
SELECT 10 - 3 + 2;
--- returns:
9

--- unary minus binds tightest
SELECT -2 * 3;
--- returns:
-6

--- parentheses override precedence
SELECT (1 + 2) * 3;
--- returns:
9


---- Boolean Precedence ----

--- AND binds tighter than OR
CREATE TABLE t1 (id INTEGER, a INTEGER, b INTEGER, c INTEGER);
INSERT INTO t1 VALUES (1, 10, 20, 999);
INSERT INTO t1 VALUES (2, 25, 5, 5);
INSERT INTO t1 VALUES (3, 15, 15, 15);
SELECT id FROM t1 WHERE a < b OR a = b AND b = c ORDER BY id;
--- returns:
1
3

--- NOT binds tighter than AND
SELECT NOT FALSE AND FALSE;
--- returns:
FALSE

--- NOT NOT is supported
SELECT NOT NOT TRUE;
--- returns:
TRUE

--- NOT NOT FALSE evaluates correctly
SELECT NOT NOT FALSE;
--- returns:
FALSE


---- BETWEEN ----

--- BETWEEN is inclusive on both ends
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 5);
INSERT INTO t1 VALUES (2, 10);
INSERT INTO t1 VALUES (3, 15);
INSERT INTO t1 VALUES (4, 20);
SELECT id FROM t1 WHERE val BETWEEN 10 AND 15 ORDER BY id;
--- returns:
2
3

--- NOT BETWEEN excludes the range
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 5);
INSERT INTO t1 VALUES (2, 10);
INSERT INTO t1 VALUES (3, 15);
INSERT INTO t1 VALUES (4, 20);
SELECT id FROM t1 WHERE val NOT BETWEEN 10 AND 15 ORDER BY id;
--- returns:
1
4

--- BETWEEN with expressions as bounds
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 5);
INSERT INTO t1 VALUES (2, 10);
INSERT INTO t1 VALUES (3, 15);
INSERT INTO t1 VALUES (4, 20);
SELECT id FROM t1 WHERE val BETWEEN 5 + 5 AND 20 - 5 ORDER BY id;
--- returns:
2
3

--- BETWEEN with NULL returns no rows
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 5);
INSERT INTO t1 VALUES (2, 10);
INSERT INTO t1 VALUES (3, 15);
INSERT INTO t1 VALUES (4, 20);
SELECT id FROM t1 WHERE val BETWEEN NULL AND 15 ORDER BY id;
--- returns:

--- BETWEEN with incompatible types raises error
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 5);
SELECT id FROM t1 WHERE val BETWEEN 'a' AND 'z';
--- returns error:
validation_error
