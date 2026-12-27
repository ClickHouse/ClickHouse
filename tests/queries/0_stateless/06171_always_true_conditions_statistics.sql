-- `optimize_skip_always_true_conditions` with the ranges of column statistics: a NULL, a NaN or a pending
-- update of a part keeps the conjunct.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET use_query_condition_cache = 0, use_query_cache = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET materialize_statistics_on_insert = 1;
SET use_statistics = 1, use_statistics_for_part_pruning = 1, min_marks_per_part_to_load_statistics = 0;
SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS atc_statistics;

CREATE TABLE atc_statistics (k UInt64, v UInt32, w Nullable(UInt32), f Float64)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi', auto_statistics_types = 'basic',
    add_minmax_index_for_numeric_columns = 0, enable_block_number_column = 1, enable_block_offset_column = 1;

SYSTEM STOP MERGES atc_statistics;

-- `v`, `w` and `f` are in [0, 99] in the first part and in [100, 199] in the other two.
-- The third part has NULLs in `w` and a NaN in `f`.
INSERT INTO atc_statistics SELECT number, number % 100, number % 100, number % 100 FROM numbers(1000);
INSERT INTO atc_statistics SELECT number, 100 + number % 100, 100 + number % 100, 100 + number % 100 FROM numbers(1000, 1000);
INSERT INTO atc_statistics SELECT number, 100 + number % 100, if(number % 7 = 0, NULL, 100 + number % 100), if(number = 2004, nan, 100 + number % 100)
FROM numbers(2000, 1000);

SELECT 'not nullable';
SELECT count(), sum(k) FROM atc_statistics PREWHERE v >= 100 AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 0;
SELECT count(), sum(k) FROM atc_statistics PREWHERE v >= 100 AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 1, log_comment = 'atc_statistics_v';

SELECT 'nullable';
SELECT count(), sum(k) FROM atc_statistics PREWHERE w >= 100 AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 0;
SELECT count(), sum(k) FROM atc_statistics PREWHERE w >= 100 AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 1, log_comment = 'atc_statistics_w';

SELECT 'float';
SELECT count(), sum(k) FROM atc_statistics PREWHERE f >= 100 AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 0;
SELECT count(), sum(k) FROM atc_statistics PREWHERE f >= 100 AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 1, log_comment = 'atc_statistics_f';

-- The statistics of the second part do not describe the updated row.
UPDATE atc_statistics SET v = 0 WHERE k = 1500;

SELECT 'patch part';
SELECT count(), sum(k) FROM atc_statistics PREWHERE v >= 100 AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 0;
SELECT count(), sum(k) FROM atc_statistics PREWHERE v >= 100 AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 1;

SYSTEM FLUSH LOGS query_log;

-- `v` is proven in the second and the third part, `w` only in the second, `f` nowhere.
SELECT 'events';
SELECT log_comment, ProfileEvents['PrewhereConditionsSkippedAsAlwaysTrue']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'atc_statistics_%'
ORDER BY log_comment;

DROP TABLE atc_statistics;
