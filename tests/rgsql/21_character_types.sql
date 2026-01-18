-- Character Types Tests
-- Tests PostgreSQL character types: TEXT, VARCHAR(n), CHAR(n)

-- Test: TEXT type accepts strings
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'hello');
SELECT name FROM t1;
----
hello

DROP TABLE t1;

-- Test: TEXT type rejects non-string values
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 123);
----
error

DROP TABLE IF EXISTS t1;

-- Test: VARCHAR(n) accepts strings within limit
CREATE TABLE t1 (id INTEGER, code VARCHAR(5));
INSERT INTO t1 VALUES (1, 'ABC');
SELECT code FROM t1;
----
ABC

DROP TABLE t1;

-- Test: VARCHAR(n) rejects strings exceeding limit
CREATE TABLE t1 (id INTEGER, code VARCHAR(5));
INSERT INTO t1 VALUES (1, 'ABCDEFGH');
----
error

DROP TABLE IF EXISTS t1;

-- Test: VARCHAR(n) truncates excess trailing spaces (PostgreSQL behavior)
CREATE TABLE t1 (id INTEGER, code VARCHAR(5));
INSERT INTO t1 VALUES (1, 'ABC  ');
SELECT code FROM t1;
----
ABC  

DROP TABLE t1;

-- Test: CHAR(n) pads shorter strings with spaces
CREATE TABLE t1 (id INTEGER, code CHAR(5));
INSERT INTO t1 VALUES (1, 'AB');
SELECT code FROM t1;
----
AB   

DROP TABLE t1;

-- Test: CHAR without length defaults to CHAR(1)
CREATE TABLE t1 (id INTEGER, code CHAR);
INSERT INTO t1 VALUES (1, 'A');
SELECT code FROM t1;
----
A

DROP TABLE t1;

-- Test: CHAR(1) rejects multi-character strings
CREATE TABLE t1 (id INTEGER, code CHAR);
INSERT INTO t1 VALUES (1, 'AB');
----
error

DROP TABLE IF EXISTS t1;

-- Test: CHAR(n) rejects strings exceeding limit (non-space chars)
CREATE TABLE t1 (id INTEGER, code CHAR(3));
INSERT INTO t1 VALUES (1, 'ABCD');
----
error

DROP TABLE IF EXISTS t1;

-- Test: CHARACTER VARYING is alias for VARCHAR
CREATE TABLE t1 (id INTEGER, name CHARACTER VARYING(10));
INSERT INTO t1 VALUES (1, 'hello');
SELECT name FROM t1;
----
hello

DROP TABLE t1;

-- Test: CHARACTER is alias for CHAR
CREATE TABLE t1 (id INTEGER, code CHARACTER(3));
INSERT INTO t1 VALUES (1, 'AB');
SELECT code FROM t1;
----
AB 

DROP TABLE t1;

-- Test: Length specifier exceeding 16KB is rejected
CREATE TABLE t1 (id INTEGER, data VARCHAR(20000));
----
error

-- Test: TEXT with NULL value
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, NULL);
SELECT name FROM t1;
----
null

DROP TABLE t1;

-- Test: VARCHAR with NULL value
CREATE TABLE t1 (id INTEGER, code VARCHAR(10));
INSERT INTO t1 VALUES (1, NULL);
SELECT code FROM t1;
----
null

DROP TABLE t1;

-- Test: UPDATE with VARCHAR length validation
CREATE TABLE t1 (id INTEGER, code VARCHAR(5));
INSERT INTO t1 VALUES (1, 'ABC');
UPDATE t1 SET code = 'ABCDEFGH' WHERE id = 1;
----
error

DROP TABLE IF EXISTS t1;

-- Test: UPDATE with CHAR padding
CREATE TABLE t1 (id INTEGER, code CHAR(5));
INSERT INTO t1 VALUES (1, 'ABC');
UPDATE t1 SET code = 'XY' WHERE id = 1;
SELECT code FROM t1;
----
XY   

DROP TABLE t1;

-- ============================================
-- COMPARISON TESTS
-- ============================================

-- Test: TEXT equality comparison
CREATE TABLE t1 (id INTEGER, a TEXT, b TEXT);
INSERT INTO t1 VALUES (1, 'hello', 'hello');
INSERT INTO t1 VALUES (2, 'hello', 'world');
SELECT id FROM t1 WHERE a = b;
----
1

DROP TABLE t1;

-- Test: VARCHAR equality comparison
CREATE TABLE t1 (id INTEGER, a VARCHAR(10), b VARCHAR(10));
INSERT INTO t1 VALUES (1, 'abc', 'abc');
INSERT INTO t1 VALUES (2, 'abc', 'xyz');
SELECT id FROM t1 WHERE a = b;
----
1

DROP TABLE t1;

-- Test: CHAR equality ignores trailing spaces (PostgreSQL semantics)
CREATE TABLE t1 (id INTEGER, a CHAR(5), b CHAR(5));
INSERT INTO t1 VALUES (1, 'ab', 'ab');
SELECT id FROM t1 WHERE a = b;
----
1

DROP TABLE t1;

-- Test: CHAR with different input lengths compare equal after padding
CREATE TABLE t1 (id INTEGER, a CHAR(5), b CHAR(5));
INSERT INTO t1 VALUES (1, 'a', 'a');
SELECT a = b FROM t1;
----
true

DROP TABLE t1;

-- Test: VARCHAR trailing spaces ARE significant
CREATE TABLE t1 (id INTEGER, a VARCHAR(10), b VARCHAR(10));
INSERT INTO t1 VALUES (1, 'abc', 'abc   ');
SELECT a = b FROM t1;
----
false

DROP TABLE t1;

-- Test: TEXT trailing spaces ARE significant
CREATE TABLE t1 (id INTEGER, a TEXT, b TEXT);
INSERT INTO t1 VALUES (1, 'abc', 'abc   ');
SELECT a = b FROM t1;
----
false

DROP TABLE t1;

-- Test: Mixed CHAR and VARCHAR comparison
CREATE TABLE t1 (id INTEGER, c CHAR(5), v VARCHAR(10));
INSERT INTO t1 VALUES (1, 'abc', 'abc');
SELECT c = v FROM t1;
----
true

DROP TABLE t1;

-- Test: CHAR vs TEXT comparison
CREATE TABLE t1 (id INTEGER, c CHAR(5), t TEXT);
INSERT INTO t1 VALUES (1, 'abc', 'abc');
SELECT c = t FROM t1;
----
true

DROP TABLE t1;

-- Test: ORDER BY with TEXT
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'banana');
INSERT INTO t1 VALUES (2, 'apple');
INSERT INTO t1 VALUES (3, 'cherry');
SELECT name FROM t1 ORDER BY name ASC;
----
apple
banana
cherry

DROP TABLE t1;

-- Test: ORDER BY with CHAR
CREATE TABLE t1 (id INTEGER, code CHAR(3));
INSERT INTO t1 VALUES (1, 'ZZZ');
INSERT INTO t1 VALUES (2, 'AAA');
INSERT INTO t1 VALUES (3, 'MMM');
SELECT code FROM t1 ORDER BY code ASC;
----
AAA
MMM
ZZZ

DROP TABLE t1;

-- Test: GROUP BY with TEXT
CREATE TABLE t1 (id INTEGER, category TEXT, amount INTEGER);
INSERT INTO t1 VALUES (1, 'food', 10);
INSERT INTO t1 VALUES (2, 'food', 20);
INSERT INTO t1 VALUES (3, 'drink', 5);
SELECT category FROM t1 GROUP BY category ORDER BY category;
----
drink
food

DROP TABLE t1;

-- ============================================
-- EDGE CASES AND MISSING TESTS
-- ============================================

-- Test: BPCHAR is alias for CHAR
CREATE TABLE t1 (id INTEGER, code BPCHAR(3));
INSERT INTO t1 VALUES (1, 'AB');
SELECT code FROM t1;
----
AB 

DROP TABLE t1;

-- Test: Empty string in TEXT
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, '');
SELECT name FROM t1;
----


DROP TABLE t1;

-- Test: Empty string in VARCHAR
CREATE TABLE t1 (id INTEGER, code VARCHAR(5));
INSERT INTO t1 VALUES (1, '');
SELECT code FROM t1;
----


DROP TABLE t1;

-- Test: Empty string in CHAR (pads to full length)
CREATE TABLE t1 (id INTEGER, code CHAR(3));
INSERT INTO t1 VALUES (1, '');
SELECT code FROM t1;
----
   

DROP TABLE t1;

-- Test: Less than comparison
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'apple');
INSERT INTO t1 VALUES (2, 'banana');
SELECT name FROM t1 WHERE name < 'banana';
----
apple

DROP TABLE t1;

-- Test: Greater than comparison
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'apple');
INSERT INTO t1 VALUES (2, 'banana');
SELECT name FROM t1 WHERE name > 'apple';
----
banana

DROP TABLE t1;

-- Test: Less than or equal comparison
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'apple');
INSERT INTO t1 VALUES (2, 'banana');
INSERT INTO t1 VALUES (3, 'cherry');
SELECT name FROM t1 WHERE name <= 'banana' ORDER BY name;
----
apple
banana

DROP TABLE t1;

-- Test: Not equal comparison
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'apple');
INSERT INTO t1 VALUES (2, 'banana');
SELECT name FROM t1 WHERE name <> 'apple';
----
banana

DROP TABLE t1;
