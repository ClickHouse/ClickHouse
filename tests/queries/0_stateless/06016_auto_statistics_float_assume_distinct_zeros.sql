-- With `auto_statistics_assume_floats_distinct`, the zeros of a Float column count as one value of the assumed distinct
-- count, and the other values are assumed to be distinct. So `f = <non-zero>` is assumed to match one row, however many
-- zeros there are, and `f = 0` matches the zeros counted by `basic`.

SET allow_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET explain_query_plan_default = 'legacy';
SET use_statistics = 1;
SET enable_analyzer = 1;
SET optimize_move_to_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1;
-- The read is small, so without this the statistics are not loaded and the conditions are not reordered.
SET min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS t_float_zeros;

-- `auto_statistics_types` is randomized by the test harness, so pin it.
CREATE TABLE t_float_zeros
(
    f Float64,
    i Int64
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS
    auto_statistics_types = 'basic, uniq_v2',
    auto_statistics_assume_floats_distinct = 1,
    -- PREWHERE evaluates first the condition that reads the fewest bytes per rejected row. A compact part has no
    -- per-column sizes, so the order depends only on the estimated selectivity, which the test checks. The test harness
    -- randomizes `min_bytes_for_wide_part`, so compact parts are pinned.
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000;

-- 9000 zeros and 1000 distinct other values in `f`, 2000 values of 5 rows each in `i`.
INSERT INTO t_float_zeros SELECT if(number % 10 = 0, number + 0.5, 0), number % 2000 FROM numbers(10000);

-- `f = 100.5` is assumed to match one row, `i = 10` matches five: `f` is evaluated first.
-- The `EXPLAIN` lines are trimmed: their indentation depends on the plan, e.g. with parallel replicas.
SELECT '-- PREWHERE, non-zero';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', ''))
FROM (EXPLAIN actions = 1 SELECT count() FROM t_float_zeros WHERE i = 10 AND f = 100.5)
WHERE explain LIKE '%Prewhere filter column%';

-- `f = 0` matches 9000 rows: `i` is evaluated first.
SELECT '-- PREWHERE, zero';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', ''))
FROM (EXPLAIN actions = 1 SELECT count() FROM t_float_zeros WHERE i = 10 AND f = 0)
WHERE explain LIKE '%Prewhere filter column%';

-- The estimates themselves: the cost-based optimizer shows the estimated rows of each step with `EXPLAIN estimates = 1`.
-- The outer queries read the plan through `viewExplain`, which distributed planning rejects, so only the explained query
-- turns it on.
SET distributed_plan_execute_locally = 1;
SET distributed_plan_fallback_to_local_execution = 0;
SET param__internal_cascades_cluster_node_count = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
-- Distributed aggregation cannot enforce a global `max_rows_to_group_by`, which the test config sets.
SET max_rows_to_group_by = 0;

SELECT '-- estimated rows: f = 100.5';
SELECT extract(explain, 'rows: ~[0-9.]+')
FROM (EXPLAIN estimates = 1 SELECT f FROM t_float_zeros WHERE f = 100.5 SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1)
WHERE explain LIKE '%Filter%';

SELECT '-- estimated rows: f = 0';
SELECT extract(explain, 'rows: ~[0-9.]+')
FROM (EXPLAIN estimates = 1 SELECT f FROM t_float_zeros WHERE f = 0 SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1)
WHERE explain LIKE '%Filter%';

-- The assumed distinct count: the 9000 zeros are one value, and the other 1000 values are distinct.
SELECT '-- estimated rows: GROUP BY f';
SELECT extract(explain, 'rows: ~[0-9.]+')
FROM (EXPLAIN estimates = 1 SELECT f, count() FROM t_float_zeros GROUP BY f SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1)
WHERE explain LIKE '%Aggregating%';

DROP TABLE t_float_zeros;
