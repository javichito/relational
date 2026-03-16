---- CASE Expressions ----

--- simple CASE matches values
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
SELECT id, CASE val WHEN 10 THEN 'Ten' WHEN 30 THEN 'Thirty' ELSE 'Other' END FROM t1 ORDER BY id;
--- returns:
1, 'Ten'
2, 'Other'
3, 'Thirty'
4, 'Other'

--- searched CASE evaluates boolean conditions
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
SELECT id, CASE WHEN val < 20 THEN 'Small' WHEN val <= 30 THEN 'Medium' ELSE 'Large' END FROM t1 ORDER BY id;
--- returns:
1, 'Small'
2, 'Medium'
3, 'Medium'
4, 'Large'

--- CASE without ELSE returns NULL when no match
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
SELECT id, CASE val WHEN 999 THEN 'Found' END FROM t1 WHERE id = 1;
--- returns:
1, NULL

--- simple CASE with NULL base does not match NULL condition
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (5, NULL);
SELECT id, CASE val WHEN NULL THEN 'Matched' ELSE 'No Match' END FROM t1 WHERE id = 5;
--- returns:
5, 'No Match'

--- searched CASE with NULL condition skips branch
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
SELECT id, CASE WHEN NULL THEN 'Bad' ELSE 'Good' END FROM t1 WHERE id = 1;
--- returns:
1, 'Good'

--- CASE in expressions with arithmetic on result
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
INSERT INTO t1 VALUES (2, 20);
INSERT INTO t1 VALUES (3, 30);
INSERT INTO t1 VALUES (4, 40);
INSERT INTO t1 VALUES (5, NULL);
SELECT id, CASE WHEN val > 25 THEN val * 2 ELSE val END AS computed FROM t1 ORDER BY id;
--- returns:
1, 10
2, 20
3, 60
4, 80
5, NULL
--- with columns:
id, computed

--- searched CASE WHEN with non-boolean condition raises error
CREATE TABLE t1 (id INTEGER, val INTEGER);
INSERT INTO t1 VALUES (1, 10);
SELECT CASE WHEN val THEN 'yes' ELSE 'no' END FROM t1;
--- returns error:
validation_error
