-- A join on two keys estimates which key column passes the fewest probe rows, to choose the column of its join
-- Bloom filter. Under a throwing `max_rows_to_read` the reads do not keep an analysis made for an estimate, so the
-- estimate must not analyze them.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7;
SET join_runtime_filter_exact_values_limit = 1000;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET join_runtime_bloom_filter_bytes = 4096;
SET enable_join_runtime_filters_index_analysis = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET use_query_condition_cache = 0;
SET max_rows_to_read = 20000000, read_overflow_mode = 'throw';

DROP TABLE IF EXISTS join_bloom_no_analysis_probe;
DROP TABLE IF EXISTS join_bloom_no_analysis_build;

CREATE TABLE join_bloom_no_analysis_probe (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO join_bloom_no_analysis_probe SELECT number * 1013, number % 7 FROM numbers(200000);

-- 20,000 values of `a` overflow the exact set and the 4 KiB stream filter, so the stream leaves the filter to the join.
CREATE TABLE join_bloom_no_analysis_build (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO join_bloom_no_analysis_build SELECT number * 3039, number % 7 FROM numbers(20000);

SELECT count() FROM join_bloom_no_analysis_probe AS p INNER JOIN join_bloom_no_analysis_build AS b ON p.a = b.a AND p.b = b.b
SETTINGS join_runtime_bloom_filter_built_by_join = 'auto', log_comment = 'join_bloom_no_analysis_auto';
SELECT count() FROM join_bloom_no_analysis_probe AS p INNER JOIN join_bloom_no_analysis_build AS b ON p.a = b.a AND p.b = b.b
SETTINGS join_runtime_bloom_filter_built_by_join = 'off', log_comment = 'join_bloom_no_analysis_off';

SYSTEM FLUSH LOGS query_log;
SELECT
    sumIf(ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'], log_comment = 'join_bloom_no_analysis_auto') > 0 AS left_to_join,
    sumIf(ProfileEvents['IndexAnalysisRounds'], log_comment = 'join_bloom_no_analysis_auto')
        = sumIf(ProfileEvents['IndexAnalysisRounds'], log_comment = 'join_bloom_no_analysis_off') AS same_index_analysis
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom_no_analysis_%';

DROP TABLE join_bloom_no_analysis_probe;
DROP TABLE join_bloom_no_analysis_build;
