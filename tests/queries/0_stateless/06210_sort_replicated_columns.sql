-- A column that a JOIN or an ARRAY JOIN replicated lazily is sorted by sorting its nested column and placing
-- next to each of its rows the rows that refer to it. The results must be the same as for full columns.

SET enable_lazy_columns_replication = 1;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1;
-- Otherwise the rows of the left table without a match are filtered out before the JOIN, and the sorting does not see them.
SET enable_join_runtime_filters = 0;
-- Otherwise a sorting with a limit is done before the ARRAY JOIN, where the columns are full.
SET query_plan_top_k_through_array_join = 0;

DROP TABLE IF EXISTS t_left;
DROP TABLE IF EXISTS t_right;
DROP TABLE IF EXISTS t_left_sparse;
DROP VIEW IF EXISTS v_runs;
DROP VIEW IF EXISTS v_scattered;
DROP VIEW IF EXISTS v_unmatched;
DROP VIEW IF EXISTS v_unmatched_first;
DROP VIEW IF EXISTS v_unmatched_last;
DROP VIEW IF EXISTS v_unmatched_few;
DROP VIEW IF EXISTS v_one;
DROP VIEW IF EXISTS v_sparse;

-- The values repeat in the left table as well: `s` has 50 different values in 1000 rows.
CREATE TABLE t_left (k UInt64, s String, n Nullable(String), f Nullable(Float64), a Array(String), u String, p String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_right (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_left SELECT
    number,
    'value_' || toString(number * 7 % 50),
    if(number % 3 = 0, NULL, 'n_' || toString(number % 7)),
    multiIf(number % 5 = 0, NULL, number % 5 = 1, nan, number % 5 = 2, -inf, number % 11 - 5),
    ['a_' || toString(number % 5), 'b_' || toString(number % 3)],
    'unique_' || toString(number * 13 % 1000),
    'position_' || leftPad(toString(number * 13 % 1000), 3, '0')
FROM numbers(1000);
INSERT INTO t_right SELECT number % 1000, number FROM numbers(20000);

-- A sparse column: its sorting with a limit tells only the first rows, and nothing about the other ones.
CREATE TABLE t_left_sparse (k UInt64, s String) ENGINE = MergeTree ORDER BY k SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO t_left_sparse SELECT number, if(number % 10 = 3, 'value_' || toString(number * 7 % 50), '') FROM numbers(1000);

-- Every row of the left table is repeated 20 times in a row.
CREATE VIEW v_runs AS SELECT l.s AS s, l.n AS n, l.f AS f, l.a AS a, l.u AS u, r.x AS x FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k;
-- The sorting keeps the columns replicated, and the rows that refer to one row of the left table are apart from each other.
-- (The limit is to keep the sorting where the order of the rows does not matter.)
CREATE VIEW v_scattered AS SELECT s, n, f, a, u, x FROM v_runs ORDER BY x LIMIT 1000000;
-- Half of the rows of the left table have no match, so no row refers to them: only the other half is sorted.
CREATE VIEW v_unmatched AS SELECT l.s AS s, l.n AS n, l.u AS u, r.x AS x FROM t_left AS l INNER JOIN (SELECT k, x FROM t_right WHERE x % 2 = 1) AS r ON l.k = r.k;
-- The rows without a match are the first ones in the order of `p`, or the last ones.
-- (The condition is not on the key of the JOIN, so it does not filter the left table.)
CREATE VIEW v_unmatched_first AS SELECT l.p AS p, r.x AS x FROM t_left AS l INNER JOIN (SELECT k, x FROM t_right WHERE x * 13 % 1000 >= 500) AS r ON l.k = r.k;
CREATE VIEW v_unmatched_last AS SELECT l.p AS p, r.x AS x FROM t_left AS l INNER JOIN (SELECT k, x FROM t_right WHERE x * 13 % 1000 < 500) AS r ON l.k = r.k;
-- A tenth of the rows of the left table has no match: the whole nested column is sorted, unless there is a limit.
CREATE VIEW v_unmatched_few AS SELECT l.s AS s, l.n AS n, l.u AS u, r.x AS x FROM t_left AS l INNER JOIN (SELECT k, x FROM t_right WHERE x % 10 != 3) AS r ON l.k = r.k;
-- All the rows refer to one row of the left table: they are equal, and there is nothing to sort.
CREATE VIEW v_sparse AS SELECT l.s AS s, r.x AS x FROM t_left_sparse AS l INNER JOIN t_right AS r ON l.k = r.k;
CREATE VIEW v_one AS SELECT l.u AS u, l.n AS n, r.x AS x FROM t_left AS l INNER JOIN (SELECT toUInt64(7) AS k, number AS x FROM numbers(3000)) AS r ON l.k = r.k;

SELECT '-- one key, with a limit';
SELECT s FROM v_runs ORDER BY s LIMIT 3;
SELECT s FROM v_runs ORDER BY s DESC LIMIT 3;
SELECT u FROM v_runs ORDER BY u LIMIT 3;
SELECT u FROM v_scattered ORDER BY u DESC LIMIT 3;
SELECT u FROM v_scattered ORDER BY u LIMIT 3 OFFSET 30;
SELECT u FROM v_scattered ORDER BY u DESC LIMIT 3 OFFSET 7000;
SELECT s FROM v_scattered ORDER BY s LIMIT 3 OFFSET 19000;
SELECT u FROM v_unmatched ORDER BY u LIMIT 3;
SELECT u FROM v_unmatched ORDER BY u DESC LIMIT 3 OFFSET 5000;
SELECT p FROM v_unmatched_first ORDER BY p LIMIT 3;
SELECT p FROM v_unmatched_last ORDER BY p DESC LIMIT 3;
SELECT p, x FROM v_unmatched_first ORDER BY p, x DESC LIMIT 3 OFFSET 20;
SELECT p FROM v_unmatched_first ORDER BY p LIMIT 3 OFFSET 7000;
SELECT p FROM v_unmatched_last ORDER BY p DESC LIMIT 3 OFFSET 400;
SELECT u FROM v_unmatched_few ORDER BY u DESC LIMIT 3;
SELECT u FROM v_unmatched_few ORDER BY u LIMIT 3 OFFSET 12345;
SELECT u FROM v_one ORDER BY u DESC LIMIT 2;
SELECT s FROM v_sparse ORDER BY s DESC LIMIT 3;
SELECT s FROM v_sparse ORDER BY s DESC LIMIT 3 OFFSET 600;
SELECT s FROM v_sparse ORDER BY s LIMIT 2 OFFSET 17999;
SELECT s FROM v_sparse ORDER BY s LIMIT 2 OFFSET 500;

SELECT '-- one key, all rows';
SELECT count(), cityHash64(groupArray(s)) FROM (SELECT s FROM v_runs ORDER BY s);
SELECT count(), cityHash64(groupArray(s)) FROM (SELECT s FROM v_scattered ORDER BY s DESC);
SELECT count(), cityHash64(groupArray(u)) FROM (SELECT u FROM v_scattered ORDER BY u);
SELECT count(), cityHash64(groupArray(u)) FROM (SELECT u FROM v_unmatched ORDER BY u DESC);
SELECT count(), cityHash64(groupArray(s)) FROM (SELECT s FROM v_unmatched ORDER BY s);
SELECT count(), cityHash64(groupArray(p)) FROM (SELECT p FROM v_unmatched_first ORDER BY p);
SELECT count(), cityHash64(groupArray(s)) FROM (SELECT s FROM v_sparse ORDER BY s DESC);
SELECT count(), cityHash64(groupArray(u)) FROM (SELECT u FROM v_unmatched_few ORDER BY u);
SELECT count(), cityHash64(groupArray(n)) FROM (SELECT n FROM v_unmatched_few ORDER BY n DESC NULLS FIRST);
SELECT count(), cityHash64(groupArray(a)) FROM (SELECT a FROM v_scattered ORDER BY a DESC);

SELECT '-- NULL and NaN';
SELECT n FROM v_scattered ORDER BY n LIMIT 2;
SELECT n FROM v_scattered ORDER BY n NULLS FIRST LIMIT 2;
SELECT n FROM v_scattered ORDER BY n DESC LIMIT 2;
SELECT n FROM v_scattered ORDER BY n DESC NULLS LAST LIMIT 2;
SELECT count(), cityHash64(groupArray(n)) FROM (SELECT n FROM v_scattered ORDER BY n);
SELECT count(), cityHash64(groupArray(n)) FROM (SELECT n FROM v_runs ORDER BY n DESC NULLS LAST);
SELECT f FROM v_scattered ORDER BY f LIMIT 2;
SELECT f FROM v_scattered ORDER BY f DESC LIMIT 2;
SELECT f FROM v_scattered ORDER BY f NULLS FIRST LIMIT 2 OFFSET 3999;
SELECT f FROM v_scattered ORDER BY f DESC NULLS FIRST LIMIT 2 OFFSET 7999;
SELECT count(), cityHash64(groupArray(toString(f))) FROM (SELECT f FROM v_scattered ORDER BY f);
SELECT count(), cityHash64(groupArray(toString(f))) FROM (SELECT f FROM v_runs ORDER BY f DESC NULLS FIRST);
SELECT n FROM v_unmatched ORDER BY n LIMIT 2;
SELECT n FROM v_unmatched ORDER BY n DESC NULLS LAST LIMIT 2;
SELECT n FROM v_unmatched ORDER BY n NULLS FIRST LIMIT 2 OFFSET 3339;
SELECT n FROM v_unmatched ORDER BY n DESC LIMIT 2 OFFSET 6659;
SELECT count(), cityHash64(groupArray(n)) FROM (SELECT n FROM v_unmatched ORDER BY n NULLS FIRST);
SELECT count(), cityHash64(groupArray(n)) FROM (SELECT n FROM v_unmatched ORDER BY n DESC);

SELECT '-- several keys';
SELECT s, x FROM v_scattered ORDER BY s, x LIMIT 3;
SELECT s, x FROM v_scattered ORDER BY s DESC, x DESC LIMIT 3;
SELECT s, u, x FROM v_scattered ORDER BY s, u DESC, x LIMIT 3 OFFSET 777;
SELECT x % 3, s, x FROM v_scattered ORDER BY x % 3, s DESC, x LIMIT 3;
SELECT n, s, x FROM v_scattered ORDER BY n NULLS FIRST, s DESC, x LIMIT 3 OFFSET 6666;
SELECT a, f, x FROM v_runs ORDER BY a DESC, f, x DESC LIMIT 3;
SELECT count(), cityHash64(groupArray((s, u, x))) FROM (SELECT s, u, x FROM v_scattered ORDER BY s, u DESC, x);
SELECT count(), cityHash64(groupArray((x % 7, n, s, x))) FROM (SELECT n, s, x FROM v_scattered ORDER BY x % 7, n, s DESC, x);
SELECT count(), cityHash64(groupArray((s, x))) FROM (SELECT s, x FROM v_unmatched ORDER BY s DESC, x);
SELECT s, x FROM v_unmatched ORDER BY s, x DESC LIMIT 3 OFFSET 4000;
SELECT n, u, x FROM v_unmatched ORDER BY n DESC, u, x LIMIT 3 OFFSET 2500;
SELECT p, x FROM v_unmatched_first ORDER BY p DESC, x LIMIT 3 OFFSET 9000;
SELECT count(), cityHash64(groupArray((n, s, x))) FROM (SELECT n, s, x FROM v_unmatched ORDER BY n NULLS FIRST, s DESC, x);
SELECT s, x FROM v_unmatched_few ORDER BY s DESC, x LIMIT 3 OFFSET 9000;
SELECT count(), cityHash64(groupArray((n, s, x))) FROM (SELECT n, s, x FROM v_unmatched_few ORDER BY n NULLS FIRST, s, x DESC);
SELECT u, x FROM v_one ORDER BY u DESC, x DESC LIMIT 3;
SELECT s, x FROM v_sparse ORDER BY s DESC, x LIMIT 3;
SELECT s, x FROM v_sparse ORDER BY s, x DESC LIMIT 3 OFFSET 17998;
SELECT u, x FROM v_one ORDER BY u, x LIMIT 3 OFFSET 2000;
SELECT count(), cityHash64(groupArray((n, x))) FROM (SELECT n, x FROM v_one ORDER BY n NULLS FIRST, x);

SELECT '-- after a filter';
SELECT u, x FROM v_runs WHERE x % 7 = 0 ORDER BY u, x LIMIT 3;
SELECT u, x FROM v_scattered WHERE x % 101 = 0 ORDER BY u DESC, x LIMIT 3;
SELECT count(), cityHash64(groupArray((s, x))) FROM (SELECT s, x FROM v_scattered WHERE x % 3 = 1 ORDER BY s, x);

SELECT '-- ARRAY JOIN';
-- The rows with empty arrays are not referred to.
SELECT u, y FROM t_left ARRAY JOIN range(k % 4) AS y ORDER BY u DESC, y LIMIT 3;
SELECT s FROM t_left ARRAY JOIN range(k % 4) AS y ORDER BY s LIMIT 2 OFFSET 500;
SELECT p FROM t_left ARRAY JOIN range(if(p >= 'position_500', 3, 0)) AS y ORDER BY p LIMIT 2;
SELECT p, y FROM t_left ARRAY JOIN range(if(p < 'position_500', 3, 0)) AS y ORDER BY p DESC, y LIMIT 2 OFFSET 2;
SELECT count(), cityHash64(groupArray((u, y))) FROM (SELECT u, y FROM t_left ARRAY JOIN range(k % 4) AS y ORDER BY u, y DESC);
SELECT count(), cityHash64(groupArray(n)) FROM (SELECT n FROM t_left ARRAY JOIN range(10) AS y ORDER BY n DESC);

SELECT '-- window functions and LIMIT BY';
SELECT s, x, row_number() OVER (PARTITION BY s ORDER BY u DESC, x) AS r FROM v_scattered ORDER BY s, r LIMIT 3 OFFSET 399;
SELECT s, x FROM v_scattered ORDER BY s DESC, x LIMIT 1 BY s LIMIT 3;

DROP VIEW v_runs;
DROP VIEW v_scattered;
DROP VIEW v_unmatched;
DROP VIEW v_unmatched_first;
DROP VIEW v_unmatched_last;
DROP VIEW v_unmatched_few;
DROP VIEW v_one;
DROP VIEW v_sparse;
DROP TABLE t_left;
DROP TABLE t_right;
DROP TABLE t_left_sparse;
