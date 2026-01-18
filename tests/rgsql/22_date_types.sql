---- Date/Time Types: PostgreSQL Compliant (ISO 8601 only) ----

--- can create table with DATE column
CREATE TABLE t1(val DATE);
--- returns status ok

--- can create table with TIME column
CREATE TABLE t1(val TIME);
--- returns status ok

--- can create table with TIMESTAMP column
CREATE TABLE t1(val TIMESTAMP);
--- returns status ok

--- can create table with TIMESTAMPTZ column
CREATE TABLE t1(val TIMESTAMPTZ);
--- returns status ok

--- can create table with TIMESTAMP WITH TIME ZONE column
CREATE TABLE t1(val TIMESTAMP WITH TIME ZONE);
--- returns status ok

--- can create table with INTERVAL column
CREATE TABLE t1(val INTERVAL);
--- returns status ok

--- can insert and select DATE using typed literal
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES(DATE '2024-01-15');
SELECT val FROM t1;
--- returns:
2024-01-15

--- can insert and select DATE using string
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-12-25');
SELECT val FROM t1;
--- returns:
2024-12-25

--- DATE validates month range
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-13-01');
--- returns error:
validation_error

--- DATE validates day range
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-02-30');
--- returns error:
validation_error

--- can insert and select TIME
CREATE TABLE t1(val TIME);
INSERT INTO t1 VALUES(TIME '14:30:45');
SELECT val FROM t1;
--- returns:
14:30:45

--- TIME accepts fractional seconds
CREATE TABLE t1(val TIME);
INSERT INTO t1 VALUES('09:15:30.123456');
SELECT val FROM t1;
--- returns:
09:15:30.123456

--- TIME validates hour range
CREATE TABLE t1(val TIME);
INSERT INTO t1 VALUES('25:00:00');
--- returns error:
validation_error

--- can insert and select TIMESTAMP
CREATE TABLE t1(val TIMESTAMP);
INSERT INTO t1 VALUES(TIMESTAMP '2024-06-15 10:30:00');
SELECT val FROM t1;
--- returns:
2024-06-15T10:30:00

--- TIMESTAMP accepts T separator
CREATE TABLE t1(val TIMESTAMP);
INSERT INTO t1 VALUES('2024-06-15T10:30:00');
SELECT val FROM t1;
--- returns:
2024-06-15T10:30:00

--- can insert and select TIMESTAMPTZ with Z suffix
CREATE TABLE t1(val TIMESTAMPTZ);
INSERT INTO t1 VALUES(TIMESTAMPTZ '2024-06-15T10:30:00Z');
SELECT val FROM t1;
--- returns:
2024-06-15T10:30:00.000Z

--- can insert and select TIMESTAMPTZ with offset
CREATE TABLE t1(val TIMESTAMPTZ);
INSERT INTO t1 VALUES('2024-06-15T10:30:00+02:00');
SELECT val FROM t1;
--- returns:
2024-06-15T08:30:00.000Z

--- can insert and select INTERVAL
CREATE TABLE t1(val INTERVAL);
INSERT INTO t1 VALUES(INTERVAL '1 day');
SELECT val FROM t1;
--- returns:
P1D

--- INTERVAL accepts complex formats
CREATE TABLE t1(val INTERVAL);
INSERT INTO t1 VALUES('2 years 3 months 10 days');
SELECT val FROM t1;
--- returns:
P2Y3M10D

--- INTERVAL accepts hours minutes seconds
CREATE TABLE t1(val INTERVAL);
INSERT INTO t1 VALUES('5 hours 30 minutes 15 seconds');
SELECT val FROM t1;
--- returns:
PT5H30M15S

--- can insert NULL into date/time columns
CREATE TABLE t1(d DATE, t TIME, ts TIMESTAMP, tz TIMESTAMPTZ, iv INTERVAL);
INSERT INTO t1 VALUES(NULL, NULL, NULL, NULL, NULL);
SELECT d, t, ts, tz, iv FROM t1;
--- returns:
NULL, NULL, NULL, NULL, NULL

--- DATE column rejects integer
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES(12345);
--- returns error:
validation_error

--- can compare DATE values
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-01-15');
INSERT INTO t1 VALUES('2024-06-20');
INSERT INTO t1 VALUES('2023-12-01');
SELECT val FROM t1 ORDER BY val;
--- returns:
2023-12-01
2024-01-15
2024-06-20

--- can filter by DATE
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-01-15');
INSERT INTO t1 VALUES('2024-06-20');
SELECT val FROM t1 WHERE val = DATE '2024-01-15';
--- returns:
2024-01-15

--- can update DATE column
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-01-15');
UPDATE t1 SET val = '2025-12-31';
SELECT val FROM t1;
--- returns:
2025-12-31

--- can compare TIMESTAMP values
CREATE TABLE t1(val TIMESTAMP);
INSERT INTO t1 VALUES('2024-01-15T10:00:00');
INSERT INTO t1 VALUES('2024-01-15T15:30:00');
SELECT val FROM t1 ORDER BY val;
--- returns:
2024-01-15T10:00:00
2024-01-15T15:30:00

--- DATE greater than comparison
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-01-15');
INSERT INTO t1 VALUES('2024-06-20');
INSERT INTO t1 VALUES('2023-12-01');
SELECT val FROM t1 WHERE val > DATE '2024-01-01';
--- returns:
2024-01-15
2024-06-20

--- DATE less than comparison
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-01-15');
INSERT INTO t1 VALUES('2024-06-20');
INSERT INTO t1 VALUES('2023-12-01');
SELECT val FROM t1 WHERE val < DATE '2024-02-01';
--- returns:
2024-01-15
2023-12-01

--- DATE greater than or equal comparison
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-01-15');
INSERT INTO t1 VALUES('2024-06-20');
SELECT val FROM t1 WHERE val >= DATE '2024-01-15';
--- returns:
2024-01-15
2024-06-20

--- DATE less than or equal comparison
CREATE TABLE t1(val DATE);
INSERT INTO t1 VALUES('2024-01-15');
INSERT INTO t1 VALUES('2024-06-20');
SELECT val FROM t1 WHERE val <= DATE '2024-01-15';
--- returns:
2024-01-15

--- TIMESTAMP greater than comparison
CREATE TABLE t1(val TIMESTAMP);
INSERT INTO t1 VALUES('2024-01-15T10:00:00');
INSERT INTO t1 VALUES('2024-01-15T15:30:00');
INSERT INTO t1 VALUES('2024-01-15T08:00:00');
SELECT val FROM t1 WHERE val > TIMESTAMP '2024-01-15 09:00:00';
--- returns:
2024-01-15T10:00:00
2024-01-15T15:30:00

--- TIMESTAMP less than comparison
CREATE TABLE t1(val TIMESTAMP);
INSERT INTO t1 VALUES('2024-01-15T10:00:00');
INSERT INTO t1 VALUES('2024-01-15T15:30:00');
SELECT val FROM t1 WHERE val < TIMESTAMP '2024-01-15 12:00:00';
--- returns:
2024-01-15T10:00:00

--- TIMESTAMPTZ validates invalid day
CREATE TABLE t1(val TIMESTAMPTZ);
INSERT INTO t1 VALUES('2024-02-30T10:00:00Z');
--- returns error:
validation_error

--- INTERVAL rejects invalid ISO 8601 format
CREATE TABLE t1(val INTERVAL);
INSERT INTO t1 VALUES('pizza');
--- returns error:
validation_error

--- cannot compare DATE with TIME
CREATE TABLE t1(d DATE, t TIME);
INSERT INTO t1 VALUES('2024-01-15', '10:00:00');
SELECT * FROM t1 WHERE d > t;
--- returns error:
validation_error

--- fractional seconds sort correctly
CREATE TABLE t1(val TIME);
INSERT INTO t1 VALUES('10:30:00.5');
INSERT INTO t1 VALUES('10:30:00.09');
INSERT INTO t1 VALUES('10:30:00.1');
SELECT val FROM t1 ORDER BY val;
--- returns:
10:30:00.090000
10:30:00.100000
10:30:00.500000
