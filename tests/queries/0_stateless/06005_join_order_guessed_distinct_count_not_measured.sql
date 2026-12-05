-- Without `uniq` statistics, the distinct count of a column is the span of its bounds if its values are counted by
-- integers, and otherwise a guess of 10% of the rows (`SyntheticFallback`). The join order takes only a measured count:
-- the guess made the selectivity of a join look measured and, as the larger count of the two keys, replaced a measured
-- count of the other key. A key with the guess is now costed like a key without statistics.

SET explain_query_plan_default = 'legacy';
SET allow_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET use_statistics = 1;
-- The parts are small: load their statistics whatever their number of marks.
SET min_marks_per_part_to_load_statistics = 0;
SET enable_parallel_replicas = 0;
-- Pinned because the test asserts on the estimates of the joins.
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'greedy';
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
SET enable_join_transitive_predicates = 0;
SET use_hash_table_stats_for_join_reordering = 0;
SET collect_hash_table_stats_during_joins = 0;

DROP TABLE IF EXISTS t_guess_fact;
DROP TABLE IF EXISTS t_guess_dim;
DROP TABLE IF EXISTS t_guess_small;

-- `basic` statistics only: the `String` columns get the guess, 10000 in `t_guess_fact` and 50 in `t_guess_dim`, and the
-- `UInt8` columns the span of their bounds, 5. `f.s` refers to the 500 unique values of `d.s`.
CREATE TABLE t_guess_fact (s String, c String, u UInt8)
ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic';
INSERT INTO t_guess_fact SELECT toString(number % 500), toString(number % 5), number % 5 FROM numbers(100000);
OPTIMIZE TABLE t_guess_fact FINAL;

CREATE TABLE t_guess_dim (s String, u UInt8, k String)
ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic';
INSERT INTO t_guess_dim SELECT toString(number), number % 5, toString(number % 100) FROM numbers(500);
OPTIMIZE TABLE t_guess_dim FINAL;

-- `uniq_v2` counts the 5 values of `m.c` and the 100 values of `m.k` exactly.
CREATE TABLE t_guess_small (c String, k String)
ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_guess_small SELECT toString(number % 5), toString(number % 100) FROM numbers(1000);
OPTIMIZE TABLE t_guess_small FINAL;

-- With the guesses, 100000 * 500 / max(10000, 50) = 5000 rows. Without a measured count, a join of two tables of known
-- sizes is taken as one of a foreign key with a unique key, which keeps the rows of the larger table.
SELECT '-- the guess on both keys: the rows of the larger table';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_guess_fact AS f JOIN t_guess_dim AS d ON f.s = d.s
)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';
SELECT count() FROM t_guess_fact AS f JOIN t_guess_dim AS d ON f.s = d.s;

-- After a filter, the guess is clamped to the estimated rows, here 1000 by the default selectivity of `=` without `uniq`,
-- which made the key look unique: 1000 * 500 / max(1000, 50) = 500 rows. Now the join keeps the rows of the larger side.
SELECT '-- the guess clamped to the rows of a filtered table: the rows of the larger table';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_guess_fact AS f JOIN t_guess_dim AS d ON f.s = d.s WHERE f.c = '1'
)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';

-- The guess of 10000 for `f.c` replaced the measured 5 of `m.c`: 1000 * 100000 / max(5, 10000) = 10000 rows. Now the
-- measured count alone gives 1000 * 100000 / 5.
SELECT '-- a measured count on one key and the guess on the other: the measured count';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_guess_small AS m JOIN t_guess_fact AS f ON m.c = f.c
)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';
SELECT count() FROM t_guess_small AS m JOIN t_guess_fact AS f ON m.c = f.c;

-- The span of the bounds is a measured count: 100000 * 500 / 5.
SELECT '-- the span of the bounds on both keys';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_guess_fact AS f JOIN t_guess_dim AS d ON f.u = d.u
)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';
SELECT count() FROM t_guess_fact AS f JOIN t_guess_dim AS d ON f.u = d.u;

-- The join of two tables with the third takes the largest measured count of the keys of a class on both sides, which
-- skips the guesses: f ⋈ d keeps the 100000 rows of `f`, and its join with `m` 100000 * 1000 / 5, by the 5 of `m.c`.
-- With the guesses, f ⋈ d gave 5000 rows, and its join with `m` 5000 * 1000 / max(5, 10000) = 500.
SELECT '-- three tables: the measured count of the key of the third table';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_guess_small AS m JOIN t_guess_fact AS f ON m.c = f.c JOIN t_guess_dim AS d ON f.s = d.s
)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_guess_small AS m JOIN t_guess_fact AS f ON m.c = f.c JOIN t_guess_dim AS d ON f.s = d.s
    SETTINGS query_plan_optimize_join_order_algorithm = 'dpsub'
)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';
SELECT count() FROM t_guess_small AS m JOIN t_guess_fact AS f ON m.c = f.c JOIN t_guess_dim AS d ON f.s = d.s;

-- A join lowers the distinct count of each key to that of the other key, but not to a guess: `m.k` keeps its 100 values
-- through m ⋈ d, which the aggregation estimates as its groups. The guess of 50 for `d.k` made them 50.
SELECT '-- a guess does not lower the measured count of the other key';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM
    (
        SELECT m.k AS k, count() AS c FROM t_guess_small AS m JOIN t_guess_dim AS d ON m.k = d.k GROUP BY m.k
    ) AS g JOIN t_guess_dim AS d2 ON g.k = d2.k
)
WHERE explain LIKE '%Join:%';
SELECT count() FROM (SELECT m.k FROM t_guess_small AS m JOIN t_guess_dim AS d ON m.k = d.k GROUP BY m.k);

DROP TABLE t_guess_fact;
DROP TABLE t_guess_dim;
DROP TABLE t_guess_small;
