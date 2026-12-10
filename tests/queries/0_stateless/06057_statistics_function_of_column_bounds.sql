-- Random settings limits: use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_limit=(10, None); query_plan_optimize_join_order_randomize=(0, 0); allow_reorder_prewhere_conditions=(1, 1); optimize_move_to_prewhere=(1, 1)
-- A comparison of a function of a column with a constant is estimated from the bounds of the column when they decide it:
-- every row matches (`toFloat64(x) > 0` with `x` in [100, 199]) or no row matches. Otherwise the default stays.

SET enable_parallel_replicas = 0;
SET min_marks_per_part_to_load_statistics = 0; -- the default 64 skips the statistics of these small parts
SET use_statistics_for_part_pruning = 0; -- else the part is pruned before a condition that no row matches is estimated

-- The implicit min-max indices would prune the granules before the statistics estimate the conditions below.
DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS part2;
DROP TABLE IF EXISTS tz;
DROP TABLE IF EXISTS dim;

CREATE TABLE tab (k UInt32, x Float64, i Int64, in_ Nullable(Int64), t DateTime('UTC'), s String) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, auto_statistics_types = 'basic', add_minmax_index_for_numeric_columns = 0;
INSERT INTO tab SELECT number, 100 + number % 100, 100 + number % 100, if(number % 4 = 0, NULL, 100 + number % 100),
    toDateTime('2026-01-01 00:00:00', 'UTC') + number, randomPrintableASCII(100) FROM numbers(20000);
CREATE TABLE dim (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO dim SELECT number FROM numbers(500);

SELECT '-- every row matches';
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND toFloat64(x) > 0) WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND x + 1 > 0) WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND -i < 0) WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND toDate(t) >= '2026-01-01') WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- no row matches';
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND toInt64(i) > 1000) WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND toInt64(in_) < 0) WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- the default stays: NaN hidden by the bounds of a float, NULL turned into a value, a set';
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND toFloat64(x) > 1000) WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND ifNull(in_, -1) < 0) WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND toInt64(i) IN (1, 2)) WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- negated and merged with a condition on the column';
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND NOT (toInt64(i) > 0)) WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT extract(explain, 'tab\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tab, dim WHERE tab.k = dim.k AND toInt64(i) > 0 AND i < 150) WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- a part without statistics: the bounds do not cover its rows';
CREATE TABLE part2 (k UInt32, i Int64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic', add_minmax_index_for_numeric_columns = 0;
SYSTEM STOP MERGES part2;
INSERT INTO part2 SELECT number, 100 + number FROM numbers(100);
INSERT INTO part2 SELECT number, 2000 + number FROM numbers(100) SETTINGS materialize_statistics_on_insert = 0;
SELECT extract(explain, 'part2\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM part2, dim WHERE part2.k = dim.k AND toInt64(i) > 1000) WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- statistics written before a time zone change of the column';
CREATE TABLE tz (k UInt32, t DateTime('UTC')) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic';
SYSTEM STOP MERGES tz;
INSERT INTO tz SELECT number, toDateTime('2026-01-01 20:00:00', 'UTC') + number % 3600 FROM numbers(1000);
ALTER TABLE tz MODIFY COLUMN t DateTime('Asia/Tokyo');
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'tz';
SELECT count() FROM tz WHERE toDate(t) = '2026-01-02';
SELECT extract(explain, 'tz\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM tz, dim WHERE tz.k = dim.k AND toDate(t) = '2026-01-02') WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- PREWHERE runs the selective condition first: toFloat64(x) > 0 rejects no row';
SET explain_query_plan_default = 'legacy';
SELECT position(prewhere_line, 'equals(s') > 0
   AND position(prewhere_line, 'equals(s') < position(prewhere_line, 'greater(toFloat64(x)')
FROM (
    SELECT extractAll(replaceRegexpAll(explain, '__table1\.', ''), 'Prewhere filter column: ([^\n]+)')[1] AS prewhere_line FROM (
        EXPLAIN actions = 1 SELECT count() FROM tab WHERE toFloat64(x) > 0 AND s = 'absent'
    ) WHERE explain LIKE '%Prewhere filter column%'
);
SELECT count() FROM tab WHERE toFloat64(x) > 0 AND s = 'absent';

DROP TABLE tab;
DROP TABLE part2;
DROP TABLE tz;
DROP TABLE dim;
