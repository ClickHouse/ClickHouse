-- With column statistics, the row estimate of a `MergeTree` read is the selectivity of its filter times the rows of the
-- whole selected parts. The read returns only rows of the granules that the primary key selected, so their rows cap the
-- estimate, and the distinct count of every column with it.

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

DROP TABLE IF EXISTS t_cap_one_part;
DROP TABLE IF EXISTS t_cap_four_parts;
DROP TABLE IF EXISTS t_cap_dim;

-- Granules of 64 rows. `k` has no `uniq` statistics, and its 1000 values are sparse, so that the span of its bounds is
-- above the rows: its distinct count is the guess of 10% of the rows.
CREATE TABLE t_cap_one_part
(
    id UInt64 STATISTICS(basic, uniq_v2),
    x UInt64 STATISTICS(basic, uniq_v2),
    k UInt64 STATISTICS(basic)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = '10Mi', auto_statistics_types = '';

INSERT INTO t_cap_one_part SELECT number, number % 1000, number % 1000 * 1000 FROM numbers(100000);
OPTIMIZE TABLE t_cap_one_part FINAL;

-- Four parts with ids across the whole range: the part `j` holds the ids `4 * n + j`.
CREATE TABLE t_cap_four_parts (id UInt64, x UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = '10Mi', auto_statistics_types = 'basic, uniq_v2';

SYSTEM STOP MERGES t_cap_four_parts;
INSERT INTO t_cap_four_parts SELECT 4 * number, number % 1000 FROM numbers(25000);
INSERT INTO t_cap_four_parts SELECT 4 * number + 1, number % 1000 FROM numbers(25000);
INSERT INTO t_cap_four_parts SELECT 4 * number + 2, number % 1000 FROM numbers(25000);
INSERT INTO t_cap_four_parts SELECT 4 * number + 3, number % 1000 FROM numbers(25000);

-- 100 distinct values of `k`: `uniq_v2` is exact up to 128.
CREATE TABLE t_cap_dim (k UInt64, y UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';

INSERT INTO t_cap_dim SELECT number % 100, number FROM numbers(1000);
OPTIMIZE TABLE t_cap_dim FINAL;

SELECT table, count(), sum(rows) FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't_cap_%' AND active
GROUP BY table ORDER BY table;

-- `intDiv(id, 10) = 5` holds for the ids 50 to 59 (10 rows). The statistics estimate it by the default selectivity of 1%.
SELECT '-- one part: 1% of 100000 rows, capped at the 64 rows of the selected granule';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_cap_one_part AS f JOIN t_cap_dim AS d ON f.x = d.k WHERE intDiv(f.id, 10) = 5
)
WHERE explain LIKE '%Join:%';

SELECT '-- four parts: 1% of 100000 rows, capped at the 256 rows of the first granule of each part';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_cap_four_parts AS f JOIN t_cap_dim AS d ON f.x = d.k WHERE intDiv(f.id, 10) = 5
)
WHERE explain LIKE '%Join:%';

SELECT '-- an estimate of 51 rows below the 50048 selected rows stays';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_cap_one_part AS f JOIN t_cap_dim AS d ON f.k = d.k WHERE f.id < 50000 AND f.x = 7
)
WHERE explain LIKE '%Join:%';

SELECT '-- no selected granule: the read is empty';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_cap_one_part AS f JOIN t_cap_dim AS d ON f.x = d.k WHERE intDiv(f.id, 10) = 1000000
)
WHERE explain LIKE '%Join:%';

-- The 1000 distinct values that the statistics estimate for `k` after the filter (the guess, capped at the estimated
-- rows) are capped at the 64 rows too. An aggregation by `k` over the join with `d`, which keeps 64 * 1000 / 100 = 640
-- rows, estimates its groups by them: 64; without the cap of the distinct count they would be 640, the 1000 capped at
-- the rows of the join. The join order does not take the guess as a distinct count of a join key.
SELECT '-- the distinct count of a column is capped with the rows';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM
    (
        SELECT f.k AS k, count() AS c FROM t_cap_one_part AS f JOIN t_cap_dim AS d ON f.x = d.k WHERE intDiv(f.id, 10) = 5
        GROUP BY f.k
    ) AS g JOIN t_cap_dim AS d2 ON g.k = d2.k
)
WHERE explain LIKE '%Join:%';

SELECT '-- without statistics: the selected rows';
SELECT trimLeft(explain) FROM
(
    EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_cap_one_part AS f JOIN t_cap_dim AS d ON f.x = d.k WHERE intDiv(f.id, 10) = 5
    SETTINGS use_statistics = 0
)
WHERE explain LIKE '%Join:%';

SELECT count() FROM t_cap_one_part WHERE intDiv(id, 10) = 5;

DROP TABLE t_cap_one_part;
DROP TABLE t_cap_four_parts;
DROP TABLE t_cap_dim;
