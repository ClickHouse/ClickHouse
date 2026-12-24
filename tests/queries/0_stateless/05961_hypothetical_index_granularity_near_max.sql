-- a `GRANULARITY` near the maximum of `UInt64` gives one index window for each part
-- the twin table has a `GRANULARITY` above the marks of a part, which gives the same windows

SET use_statistics_for_part_pruning = 0;

CREATE TABLE t_near_max (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_near_max_real (a UInt64, b UInt64, INDEX idx_b b TYPE minmax GRANULARITY 1000000)
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
SYSTEM STOP MERGES t_near_max;
SYSTEM STOP MERGES t_near_max_real;
INSERT INTO t_near_max SELECT number, number FROM numbers(1000);
INSERT INTO t_near_max SELECT number, number FROM numbers(1000, 1000);
INSERT INTO t_near_max_real SELECT * FROM t_near_max WHERE a < 1000;
INSERT INTO t_near_max_real SELECT * FROM t_near_max WHERE a >= 1000;

CREATE HYPOTHETICAL INDEX idx_b ON t_near_max (b) TYPE minmax GRANULARITY 18446744073709551615;

SELECT '-- the real granules of the twin table';
SELECT extract(arrayStringConcat(groupArray(explain), '\n'), '(?s).*Granules: (\\d+/\\d+)')
FROM (EXPLAIN indexes = 1 SELECT a FROM t_near_max_real WHERE b = 1500 SETTINGS use_skip_indexes_on_data_read = 0);

SELECT '-- a full scan';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF index_scan_budget_rows = 0 SELECT a FROM t_near_max WHERE b = 1500)
WHERE match(explain, '^ +(marks|skip_ratio|empirical_status|sampled_marks):');

SELECT '-- a budget below the rows of one window';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF index_scan_budget_rows = 1 SELECT a FROM t_near_max WHERE b = 1500)
WHERE match(explain, '^ +(marks|skip_ratio|empirical_status|sampled_marks):');
