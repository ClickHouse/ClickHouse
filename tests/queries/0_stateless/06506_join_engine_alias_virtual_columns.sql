-- https://github.com/ClickHouse/ClickHouse/issues/147608

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS tj_inner;
DROP TABLE IF EXISTS tj_left;
DROP TABLE IF EXISTS tj_left_nulls;
DROP TABLE IF EXISTS tj_right;
DROP TABLE IF EXISTS tj_full;
DROP TABLE IF EXISTS tj_stored_table;

CREATE TABLE l (k UInt32) ENGINE = Memory;
INSERT INTO l VALUES (1), (2), (3);

CREATE TABLE tj_inner (k UInt32, v String, t Tuple(x UInt8), a UInt32 ALIAS k + 1, av String ALIAS upper(v)) ENGINE = Join(ALL, INNER, k);
INSERT INTO tj_inner VALUES (1, 'hi', (10)), (2, 'yo', (20)), (4, 'no', (40));

CREATE TABLE tj_left (k UInt32, v String, a UInt32 ALIAS k + 1) ENGINE = Join(ALL, LEFT, k);
INSERT INTO tj_left VALUES (1, 'hi'), (2, 'yo'), (4, 'no');

CREATE TABLE tj_left_nulls (k UInt32, v String, a UInt32 ALIAS k + 1) ENGINE = Join(ALL, LEFT, k) SETTINGS join_use_nulls = 1;
INSERT INTO tj_left_nulls VALUES (1, 'hi'), (2, 'yo'), (4, 'no');

CREATE TABLE tj_right (k UInt32, v String, a UInt32 ALIAS k + 1) ENGINE = Join(ALL, RIGHT, k);
INSERT INTO tj_right VALUES (1, 'hi'), (2, 'yo'), (4, 'no');

CREATE TABLE tj_full (k UInt32, v String, a UInt32 ALIAS k + 1) ENGINE = Join(ALL, FULL, k);
INSERT INTO tj_full VALUES (1, 'hi'), (2, 'yo'), (4, 'no');

CREATE TABLE tj_stored_table (k UInt32, _table String) ENGINE = Join(ALL, INNER, k);
INSERT INTO tj_stored_table VALUES (1, 'stored 1'), (2, 'stored 2');

-- { echoOn }

-- The column in the result.
SELECT l.k, r.a FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k ORDER BY ALL;
SELECT l.k, r.av FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k ORDER BY ALL;
SELECT l.k, r._table FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k ORDER BY ALL;
SELECT l.k, r._database = currentDatabase() FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k ORDER BY ALL;
SELECT k, a, av, r._table, r._database = currentDatabase() FROM l ALL INNER JOIN tj_inner AS r USING (k) ORDER BY ALL;

-- The column only in WHERE, only in ON, only in an aggregate function.
SELECT l.k, r.v FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k WHERE r.a = 3;
SELECT count() FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k WHERE r._table = 'tj_inner';
SELECT l.k, r.v FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k AND r.a = 3;
SELECT count(r.a) FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k;

-- A row without a match has the default value of the type, not the expression over the default values.
SELECT l.k, r.v, r.a, r._table FROM l ALL LEFT JOIN tj_left AS r ON l.k = r.k ORDER BY ALL;
SELECT l.k, r.v, r.a, r._table FROM l ALL LEFT JOIN tj_left_nulls AS r ON l.k = r.k ORDER BY ALL SETTINGS join_use_nulls = 1;
SELECT l.k, r.v, r.a, r._table FROM l ALL RIGHT JOIN tj_right AS r ON l.k = r.k ORDER BY ALL;
SELECT l.k, r.v, r.a, r._table FROM l ALL FULL JOIN tj_full AS r ON l.k = r.k ORDER BY ALL;

-- The ALIAS column is the key.
SELECT l.k, r.k FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.a ORDER BY ALL;

-- A query of stored columns still uses the prebuilt hash table.
SELECT l.k, r.t.x FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k ORDER BY ALL;
SELECT l.k, r._table FROM l ALL INNER JOIN tj_stored_table AS r ON l.k = r.k ORDER BY ALL;
SELECT count() > 0 FROM (EXPLAIN SELECT l.k, r.v FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k) WHERE explain ILIKE '%FilledJoin%';
SELECT count() > 0 FROM (EXPLAIN SELECT l.k, r.t.x FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k) WHERE explain ILIKE '%FilledJoin%';
SELECT count() > 0 FROM (EXPLAIN SELECT l.k, r._table FROM l ALL INNER JOIN tj_stored_table AS r ON l.k = r.k) WHERE explain ILIKE '%FilledJoin%';
SELECT count() > 0 FROM (EXPLAIN SELECT l.k, r.a FROM l ALL INNER JOIN tj_inner AS r ON l.k = r.k) WHERE explain ILIKE '%FilledJoin%';
SELECT l.k, r.v FROM l ALL LEFT JOIN tj_inner AS r ON l.k = r.k; -- { serverError INCOMPATIBLE_TYPE_OF_JOIN }

-- { echoOff }

DROP TABLE l;
DROP TABLE tj_inner;
DROP TABLE tj_left;
DROP TABLE tj_left_nulls;
DROP TABLE tj_right;
DROP TABLE tj_full;
DROP TABLE tj_stored_table;
