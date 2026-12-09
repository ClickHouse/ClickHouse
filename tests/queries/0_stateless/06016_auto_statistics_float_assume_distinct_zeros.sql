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

-- `auto_statistics_types` and `materialize_statistics_on_*` are randomized by the test harness, so pin them.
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
    materialize_statistics_on_merge = 1,
    -- Compact parts: column sizes are not measured, so the order depends on the estimated selectivity only.
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000;

-- 9000 zeros and 1000 distinct other values in `f`, 2000 values of 5 rows each in `i`.
INSERT INTO t_float_zeros SELECT if(number % 10 = 0, number + 0.5, 0), number % 2000 FROM numbers(10000);

-- `f = 100.5` is assumed to match one row, `i = 10` matches five: `f` is evaluated first.
-- The `EXPLAIN` lines are trimmed: their indentation depends on the plan, e.g. with parallel replicas.
SELECT 'non-zero';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', ''))
FROM (EXPLAIN actions = 1 SELECT count() FROM t_float_zeros WHERE i = 10 AND f = 100.5)
WHERE explain LIKE '%Prewhere filter column%';

-- `f = 0` matches 9000 rows: `i` is evaluated first.
SELECT 'zero';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', ''))
FROM (EXPLAIN actions = 1 SELECT count() FROM t_float_zeros WHERE i = 10 AND f = 0)
WHERE explain LIKE '%Prewhere filter column%';

DROP TABLE t_float_zeros;
