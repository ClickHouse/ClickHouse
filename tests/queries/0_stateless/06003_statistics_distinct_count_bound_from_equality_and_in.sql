-- After a filter, the distinct count of a column was the smaller of its distinct values and the estimated rows. A column
-- that the filter restricts to `x = c` has at most 1 distinct value, and to `x IN (c1, ..., cn)` at most n. The distinct
-- counts estimate the groups of an aggregation and the rows of a join, shown in the `Join` line.

SET explain_query_plan_default = 'legacy';
SET allow_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET use_statistics = 1;
-- The parts are small: load their statistics whatever their number of marks.
SET min_marks_per_part_to_load_statistics = 0;
SET enable_parallel_replicas = 0;
-- Pinned because the test asserts on the estimates in the `Join` line.
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'greedy';
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
SET transform_null_in = 0;
SET statistics_max_set_size_for_exact_selectivity_estimation = 10000;

DROP TABLE IF EXISTS t_bound;
DROP TABLE IF EXISTS t_dim;
DROP TABLE IF EXISTS t_guess_fact;
DROP TABLE IF EXISTS t_guess_dim;

-- 10000 rows: 100 distinct values of `x` and of `n`, 40 of `y`, and `f` is `x` with both `0.0` and `-0.0` for 0.
-- `uniq_v2` is exact up to 128 distinct values. An equality on `x` is estimated at 100 rows.
CREATE TABLE t_bound (id UInt64, x UInt32, y UInt32, f Float64, n Nullable(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = 'basic, uniq_v2';

INSERT INTO t_bound
SELECT number, number % 100, number % 40, if(number % 100 = 0, if(number % 200 = 0, 0.0, -0.0), toFloat64(number % 100)),
    if(number % 3 = 0, NULL, number % 100)
FROM numbers(10000);
OPTIMIZE TABLE t_bound FINAL;

CREATE TABLE t_dim (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_dim SELECT number FROM numbers(1000);
OPTIMIZE TABLE t_dim FINAL;

-- `a[N]` is the estimate of the groups. Without a bound it is the 100 distinct values of the grouping key, or the
-- estimated rows if fewer.

-- `=` and `IN` with constants converted to the column type. Duplicates and NULL are not in the set.
SELECT '-- x = 5: 1 value';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x = 5
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- x = ''5'' on an integer column: 1 value';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x = '5'
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- x IN (1, 2, 3): 3 values';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x IN (1, 2, 3)
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- x IN (1, 1, 2): 2 values';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x IN (1, 1, 2)
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- n IN (1, NULL): NULL is not in the set, 1 value';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT n, count() FROM t_bound
        WHERE n IN (1, NULL)
        GROUP BY n) AS a ON t_dim.k = a.n
)
WHERE explain LIKE '%Join:%';

SELECT '-- n IN (1, NULL) with transform_null_in = 1: nullIn is not estimated, no bound';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT n, count() FROM t_bound
        WHERE n IN (1, NULL)
        GROUP BY n) AS a ON t_dim.k = a.n
    SETTINGS transform_null_in = 1
)
WHERE explain LIKE '%Join:%';

SELECT '-- f = 0 over 0.0 and -0.0: 1 value';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT f, count() FROM t_bound
        WHERE f = 0
        GROUP BY f) AS a ON t_dim.k = a.f
)
WHERE explain LIKE '%Join:%';

-- A conjunction takes the smallest bound of each column, also of an operand it cannot merge. A disjunction of
-- points on one column gives their union.
SELECT '-- x IN (1, 2, 3) AND x IN (2, 3, 4): the intersection, 2 values';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x IN (1, 2, 3) AND x IN (2, 3, 4)
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- x IN (1, 2, 3) OR x = 10: 4 values';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x IN (1, 2, 3) OR x = 10
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- x IN (1, 2, 3) AND y = 7: 3 values of x and 1 of y';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, y, count() FROM t_bound
        WHERE x IN (1, 2, 3) AND y = 7
        GROUP BY x, y) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- x IN (1, 2, 3) AND (y = 1 OR id = 5): 3 values';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x IN (1, 2, 3) AND (y = 1 OR id = 5)
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

-- No bound: a disjunction over two columns, `!=` and `NOT IN`, a negation, and a function of the column.
SELECT '-- x = 1 OR y = 2: no bound';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x = 1 OR y = 2
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- x != 1: no bound';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x != 1
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- x NOT IN (1, 2, 3): no bound';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x NOT IN (1, 2, 3)
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- NOT (x IN (1, 2, 3) AND y = 7): no bound';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE NOT (x IN (1, 2, 3) AND y = 7)
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- NOT (x = 5 AND toString(id) LIKE ''%1%''): no bound';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE NOT (x = 5 AND toString(id) LIKE '%1%')
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

SELECT '-- intDiv(x, 10) = 5: no bound';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE intDiv(x, 10) = 5
        GROUP BY x) AS a ON t_dim.k = a.x
)
WHERE explain LIKE '%Join:%';

-- A set above `statistics_max_set_size_for_exact_selectivity_estimation` is estimated by its size, which bounds
-- the distinct values as well.
SELECT '-- x IN (0, ..., 19): 20 values';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19)
        GROUP BY x) AS a ON t_dim.k = a.x
    SETTINGS statistics_max_set_size_for_exact_selectivity_estimation = 10
)
WHERE explain LIKE '%Join:%';

SELECT '-- x IN (0, ..., 19) AND x IN (1, 2, 3): 3 values';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19) AND x IN (1, 2, 3)
        GROUP BY x) AS a ON t_dim.k = a.x
    SETTINGS statistics_max_set_size_for_exact_selectivity_estimation = 10
)
WHERE explain LIKE '%Join:%';

SELECT '-- x NOT IN (0, ..., 19): no bound';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT x, count() FROM t_bound
        WHERE x NOT IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19)
        GROUP BY x) AS a ON t_dim.k = a.x
    SETTINGS statistics_max_set_size_for_exact_selectivity_estimation = 10
)
WHERE explain LIKE '%Join:%';

-- Both sides keep 300 rows with 3 values of `x`, so the join keeps 300 * 300 / 3 rows, not 300 * 300 / 100.
SELECT '-- self join on x after x IN (1, 2, 3)';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_bound AS t1 JOIN t_bound AS t2 ON t1.x = t2.x WHERE t1.x IN (1, 2, 3)
)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';

-- `String` keys with `basic` statistics alone have the guess of 10% of the rows as their distinct count, which the join
-- order does not take: the join of two tables of known sizes keeps the rows of the larger side. A bound of the filter is
-- a fact about the rows, which the join order takes: after `s = '1'`, propagated to both sides, the keys have 1 value
-- each, and the join of the estimated 100 and 10 rows keeps 100 * 10 rows, rather than 100.
CREATE TABLE t_guess_fact (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic';
INSERT INTO t_guess_fact SELECT number, toString(number % 5) FROM numbers(10000);
CREATE TABLE t_guess_dim (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic';
INSERT INTO t_guess_dim SELECT number, toString(number % 5) FROM numbers(1000);
OPTIMIZE TABLE t_guess_fact FINAL;
OPTIMIZE TABLE t_guess_dim FINAL;

SELECT '-- an equality on keys with the guess: 1 value on each side';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_guess_fact AS f JOIN t_guess_dim AS d ON f.s = d.s WHERE f.s = '1'
)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';

SELECT '-- IN with 2 values on keys with the guess: 2 values on each side';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_guess_fact AS f JOIN t_guess_dim AS d ON f.s = d.s WHERE f.s IN ('1', '2')
)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';

SELECT '-- the true groups and rows';
SELECT count() FROM (SELECT x FROM t_bound WHERE x IN (1, 2, 3) GROUP BY x);
SELECT count() FROM (SELECT f FROM t_bound WHERE f = 0 GROUP BY f);
SELECT count() FROM (SELECT n FROM t_bound WHERE n IN (1, NULL) GROUP BY n);
SELECT count() FROM (SELECT n FROM t_bound WHERE n IN (1, NULL) GROUP BY n) SETTINGS transform_null_in = 1;
SELECT count() FROM t_bound AS t1 JOIN t_bound AS t2 ON t1.x = t2.x WHERE t1.x IN (1, 2, 3);
SELECT count() FROM t_guess_fact AS f JOIN t_guess_dim AS d ON f.s = d.s WHERE f.s = '1';
SELECT count() FROM t_guess_fact AS f JOIN t_guess_dim AS d ON f.s = d.s WHERE f.s IN ('1', '2');

DROP TABLE t_bound;
DROP TABLE t_dim;
DROP TABLE t_guess_fact;
DROP TABLE t_guess_dim;
