---- Scalar subqueries ----

--- scalar subquery returns a single value
SELECT (SELECT 1);
--- returns:
1

--- scalar subquery in arithmetic
SELECT (SELECT 2) + 3;
--- returns:
5

--- scalar subquery from table
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
SELECT (SELECT MAX(val) FROM t1);
--- returns:
30

--- scalar subquery returning zero rows yields NULL
CREATE TABLE t1 (id INTEGER);
SELECT (SELECT id FROM t1);
--- returns:
NULL

--- scalar subquery returning more than one row errors
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
SELECT (SELECT id FROM t1);
--- returns error:
validation_error

--- scalar subquery with more than one column errors
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
SELECT (SELECT id, val FROM t1);
--- returns error:
validation_error

--- scalar subquery in SELECT list
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (100);
INSERT INTO t2 VALUES (200);
INSERT INTO t2 VALUES (300);
SELECT id, (SELECT COUNT(*) FROM t2) FROM t1 ORDER BY id;
--- returns:
1, 3
2, 3


---- EXISTS subqueries ----

--- EXISTS returns TRUE when subquery yields rows
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
SELECT EXISTS (SELECT 1 FROM t1);
--- returns:
TRUE

--- EXISTS returns FALSE when subquery yields no rows
CREATE TABLE t1 (id INTEGER);
SELECT EXISTS (SELECT 1 FROM t1);
--- returns:
FALSE

--- EXISTS in WHERE clause
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
CREATE TABLE t2 (ref_id INTEGER);
INSERT INTO t2 VALUES (1);
INSERT INTO t2 VALUES (3);
SELECT id FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.ref_id = t1.id) ORDER BY id;
--- returns:
1
3

--- NOT EXISTS
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
CREATE TABLE t2 (ref_id INTEGER);
INSERT INTO t2 VALUES (1);
INSERT INTO t2 VALUES (3);
SELECT id FROM t1 WHERE NOT EXISTS (SELECT 1 FROM t2 WHERE t2.ref_id = t1.id) ORDER BY id;
--- returns:
2


---- IN subquery ----

--- IN subquery returns matching rows
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (30);
SELECT id FROM t1 WHERE val IN (SELECT x FROM t2) ORDER BY id;
--- returns:
1
3

--- NOT IN subquery excludes matching rows
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (30);
SELECT id FROM t1 WHERE val NOT IN (SELECT x FROM t2) ORDER BY id;
--- returns:
2

--- IN subquery with empty subquery returns no rows
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
CREATE TABLE t2 (x INTEGER);
SELECT id FROM t1 WHERE id IN (SELECT x FROM t2) ORDER BY id;
--- returns no rows:


--- IN subquery with multiple columns errors
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
CREATE TABLE t2 (a INTEGER, b INTEGER);
INSERT INTO t2 VALUES (1, 2);
SELECT id FROM t1 WHERE val IN (SELECT a, b FROM t2);
--- returns error:
validation_error


---- NULL semantics ----

--- IN subquery with NULL left-hand value returns NULL
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
SELECT id FROM t1 WHERE NULL IN (SELECT id FROM t1);
--- returns:


--- NOT IN subquery where subquery contains NULL returns no match
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (1);
INSERT INTO t2 VALUES (NULL);
SELECT id FROM t1 WHERE id NOT IN (SELECT x FROM t2) ORDER BY id;
--- returns:


--- EXISTS with NULLs in subquery rows still returns TRUE
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (NULL);
SELECT id FROM t1 WHERE EXISTS (SELECT x FROM t2);
--- returns:
1


---- Correlated scalar subqueries ----

--- correlated scalar subquery in SELECT list
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
CREATE TABLE t2 (ref_id INTEGER, label TEXT);
INSERT INTO t2 VALUES (1, 'alpha');
INSERT INTO t2 VALUES (2, 'beta');
INSERT INTO t2 VALUES (3, 'gamma');
SELECT id, (SELECT label FROM t2 WHERE t2.ref_id = t1.id) FROM t1 ORDER BY id;
--- returns:
1, 'alpha'
2, 'beta'
3, 'gamma'


---- Subqueries in different clauses ----

--- subquery in WHERE combined with AND
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (30);
SELECT id FROM t1 WHERE val IN (SELECT x FROM t2) AND id > 1 ORDER BY id;
--- returns:
3

--- subquery in WHERE combined with OR
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
SELECT id FROM t1 WHERE val IN (SELECT x FROM t2) OR id = 3 ORDER BY id;
--- returns:
1
3


---- Data type variety ----

--- IN subquery with text values
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
INSERT INTO t1 VALUES (3, 'Charlie');
CREATE TABLE t2 (allowed TEXT);
INSERT INTO t2 VALUES ('Alice');
INSERT INTO t2 VALUES ('Charlie');
SELECT id FROM t1 WHERE name IN (SELECT allowed FROM t2) ORDER BY id;
--- returns:
1
3

--- NOT IN with empty subquery returns all rows
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
INSERT INTO t1 VALUES (3);
CREATE TABLE t2 (x INTEGER);
SELECT id FROM t1 WHERE id NOT IN (SELECT x FROM t2) ORDER BY id;
--- returns:
1
2
3

--- nested subqueries
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
INSERT INTO t1 VALUES (3);
CREATE TABLE t2 (ref_id INTEGER);
INSERT INTO t2 VALUES (1);
INSERT INTO t2 VALUES (2);
CREATE TABLE t3 (ref_id INTEGER);
INSERT INTO t3 VALUES (1);
SELECT id FROM t1 WHERE id IN (SELECT ref_id FROM t2 WHERE ref_id IN (SELECT ref_id FROM t3)) ORDER BY id;
--- returns:
1

--- nested no-FROM subquery
SELECT (SELECT (SELECT 42));
--- returns:
42

--- correlated no-FROM subquery in SELECT list
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (7);
INSERT INTO t1 VALUES (8);
SELECT id, (SELECT t1.id) FROM t1 ORDER BY id;
--- returns:
7, 7
8, 8


---- Subquery binder validation ----

--- subquery with non-boolean WHERE errors
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
SELECT id FROM t1 WHERE id IN (SELECT id FROM t1 WHERE id);
--- returns error:
validation_error

--- subquery with aggregate in WHERE errors
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
SELECT id FROM t1 WHERE id IN (SELECT id FROM t1 WHERE COUNT(*) > 0);
--- returns error:
validation_error


---- ANY / SOME subqueries ----

--- ANY with = operator finds matching rows
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (30);
SELECT id FROM t1 WHERE val = ANY (SELECT x FROM t2) ORDER BY id;
--- returns:
1
3
--- with columns:
id

--- ANY with > operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 5);
INSERT INTO t1 VALUES (2, 15);
INSERT INTO t1 VALUES (3, 25);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (20);
SELECT id FROM t1 WHERE val > ANY (SELECT x FROM t2) ORDER BY id;
--- returns:
2
3
--- with columns:
id

--- ANY with < operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 5);
INSERT INTO t1 VALUES (2, 15);
INSERT INTO t1 VALUES (3, 25);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (20);
SELECT id FROM t1 WHERE val < ANY (SELECT x FROM t2) ORDER BY id;
--- returns:
1
2
--- with columns:
id

--- ANY with >= operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 15);
INSERT INTO t1 VALUES (3, 25);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (15);
INSERT INTO t2 VALUES (25);
SELECT id FROM t1 WHERE val >= ANY (SELECT x FROM t2) ORDER BY id;
--- returns:
2
3
--- with columns:
id

--- ANY with <= operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 15);
INSERT INTO t1 VALUES (3, 25);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (20);
SELECT id FROM t1 WHERE val <= ANY (SELECT x FROM t2) ORDER BY id;
--- returns:
1
2
--- with columns:
id

--- ANY with <> operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
SELECT id FROM t1 WHERE val <> ANY (SELECT x FROM t2) ORDER BY id;
--- returns:
2
--- with columns:
id

--- SOME is synonym for ANY
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (30);
SELECT id FROM t1 WHERE val = SOME (SELECT x FROM t2) ORDER BY id;
--- returns:
1
3
--- with columns:
id

--- ANY with empty subquery returns no rows
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
CREATE TABLE t2 (x INTEGER);
SELECT id FROM t1 WHERE id = ANY (SELECT x FROM t2);
--- returns no rows:
--- with columns:
id

--- ANY with NULL left-hand value and non-empty subquery returns NULL
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
SELECT id FROM t1 WHERE NULL = ANY (SELECT id FROM t1);
--- returns no rows:
--- with columns:
id

--- ANY with NULL in subquery results and no match returns NULL (filters out row)
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (5);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (NULL);
SELECT id FROM t1 WHERE id = ANY (SELECT x FROM t2);
--- returns no rows:
--- with columns:
id

--- ANY with NULL in subquery results but a match found returns TRUE
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (10);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (NULL);
SELECT id FROM t1 WHERE id = ANY (SELECT x FROM t2);
--- returns:
10
--- with columns:
id

--- ANY with multiple columns in subquery errors
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
CREATE TABLE t2 (a INTEGER, b INTEGER);
INSERT INTO t2 VALUES (1, 2);
SELECT id FROM t1 WHERE id = ANY (SELECT a, b FROM t2);
--- returns error:
validation_error


---- ALL subqueries ----

--- ALL with = operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (10);
SELECT id FROM t1 WHERE val = ALL (SELECT x FROM t2) ORDER BY id;
--- returns:
1
--- with columns:
id

--- ALL with > operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 5);
INSERT INTO t1 VALUES (2, 15);
INSERT INTO t1 VALUES (3, 25);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (20);
SELECT id FROM t1 WHERE val > ALL (SELECT x FROM t2) ORDER BY id;
--- returns:
3
--- with columns:
id

--- ALL with < operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 5);
INSERT INTO t1 VALUES (2, 15);
INSERT INTO t1 VALUES (3, 25);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (20);
SELECT id FROM t1 WHERE val < ALL (SELECT x FROM t2) ORDER BY id;
--- returns:
1
--- with columns:
id

--- ALL with >= operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 15);
INSERT INTO t1 VALUES (3, 25);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (25);
SELECT id FROM t1 WHERE val >= ALL (SELECT x FROM t2) ORDER BY id;
--- returns:
3
--- with columns:
id

--- ALL with <= operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 15);
INSERT INTO t1 VALUES (3, 25);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (25);
SELECT id FROM t1 WHERE val <= ALL (SELECT x FROM t2) ORDER BY id;
--- returns:
1
--- with columns:
id

--- ALL with <> operator
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (30);
SELECT id FROM t1 WHERE val <> ALL (SELECT x FROM t2) ORDER BY id;
--- returns:
2
--- with columns:
id

--- ALL with empty subquery returns all rows (vacuous truth)
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
CREATE TABLE t2 (x INTEGER);
SELECT id FROM t1 WHERE id > ALL (SELECT x FROM t2) ORDER BY id;
--- returns:
1
2
--- with columns:
id

--- ALL with NULL left-hand value returns NULL
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
SELECT id FROM t1 WHERE NULL = ALL (SELECT id FROM t1);
--- returns no rows:
--- with columns:
id

--- ALL with NULL in subquery results and all non-null pass returns NULL (filters out)
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (25);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (NULL);
SELECT id FROM t1 WHERE id > ALL (SELECT x FROM t2);
--- returns no rows:
--- with columns:
id

--- ALL with NULL in subquery results and a non-null fails returns FALSE
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (5);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (10);
INSERT INTO t2 VALUES (NULL);
SELECT id FROM t1 WHERE id > ALL (SELECT x FROM t2);
--- returns no rows:
--- with columns:
id

--- ALL with multiple columns in subquery errors
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
CREATE TABLE t2 (a INTEGER, b INTEGER);
INSERT INTO t2 VALUES (1, 2);
SELECT id FROM t1 WHERE id = ALL (SELECT a, b FROM t2);
--- returns error:
validation_error

--- ANY with text values
CREATE TABLE t1 (id INTEGER, name TEXT);
INSERT INTO t1 VALUES (1, 'Alice');
INSERT INTO t1 VALUES (2, 'Bob');
INSERT INTO t1 VALUES (3, 'Charlie');
CREATE TABLE t2 (allowed TEXT);
INSERT INTO t2 VALUES ('Alice');
INSERT INTO t2 VALUES ('Charlie');
SELECT id FROM t1 WHERE name = ANY (SELECT allowed FROM t2) ORDER BY id;
--- returns:
1
3
--- with columns:
id

--- aggregate in left operand of ANY in WHERE errors
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
INSERT INTO t1 VALUES (2);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (1);
SELECT id FROM t1 WHERE SUM(id) = ANY (SELECT x FROM t2);
--- returns error:
validation_error

--- aggregate in left operand of ALL in WHERE errors
CREATE TABLE t1 (id INTEGER);
INSERT INTO t1 VALUES (1);
CREATE TABLE t2 (x INTEGER);
INSERT INTO t2 VALUES (1);
SELECT id FROM t1 WHERE SUM(id) = ALL (SELECT x FROM t2);
--- returns error:
validation_error
