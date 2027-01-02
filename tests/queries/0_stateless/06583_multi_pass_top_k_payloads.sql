-- A cached key may disappear between runs. Finalizing an empty state of `mannWhitneyUTest` would
-- throw even though both samples are present in every group of the query.
SET query_plan_enable_optimizations = 1, query_plan_aggregation_bucket_top_k = 1, enable_adaptive_aggregator = 1, adaptive_aggregator_top_k = 1;
SET max_threads = 1, max_threads_min_free_memory_per_thread = 0, max_block_size = 1024, optimize_aggregation_in_order = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;
SET collect_hash_table_stats_during_aggregation = 1, adaptive_aggregator_top_k_cache_candidates = 1;
SET aggregate_functions_null_for_empty = 0, max_bytes_to_sort = 0, max_bytes_ratio_before_external_group_by = 0, max_bytes_before_external_group_by = 0;

DROP TABLE IF EXISTS t_payloads;
CREATE TABLE t_payloads (k String, x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS storage_policy = 'default', index_granularity = 32, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_payloads
WITH intDiv(number, 2) AS pair
SELECT if(pair % 20 < 5, concat('heavy', toString(pair % 5)), toString(pair)), number FROM numbers(33792)
SETTINGS max_block_size = 65536, min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 0, max_insert_threads = 1;

-- The arrays of all candidates together could be much larger than the result of the top group.
SELECT c, length(a) FROM (SELECT k, count() AS c, groupArray(x) AS a FROM t_payloads GROUP BY k ORDER BY c DESC LIMIT 1)
SETTINGS log_comment = 'payloads_01_array', group_by_two_level_threshold = 1,
    max_bytes_before_external_group_by = 1048576, min_bytes_before_external_group_by = 0;
SELECT c, length(a) FROM (SELECT k, count() AS c, groupArray(x) AS a FROM t_payloads GROUP BY k ORDER BY c DESC LIMIT 1)
SETTINGS adaptive_aggregator_top_k = 0, group_by_two_level_threshold = 1,
    max_bytes_before_external_group_by = 1048576, min_bytes_before_external_group_by = 0;

SELECT k, count() AS c, mannWhitneyUTest(x, x % 2) FROM t_payloads GROUP BY k ORDER BY c DESC LIMIT 5 FORMAT Null
SETTINGS log_comment = 'payloads_02_before';
TRUNCATE TABLE t_payloads;
INSERT INTO t_payloads SELECT 'heavy0', number FROM numbers(33792)
SETTINGS max_block_size = 65536, min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 0, max_insert_threads = 1;
SELECT k, count() AS c, mannWhitneyUTest(x, x % 2).1 FROM t_payloads GROUP BY k ORDER BY c DESC LIMIT 5 SETTINGS log_comment = 'payloads_03_after';
SELECT k, count() AS c, mannWhitneyUTest(x, x % 2).1 FROM t_payloads GROUP BY k ORDER BY c DESC LIMIT 5 SETTINGS adaptive_aggregator_top_k = 0;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AdaptiveAggregationMultiPassTopKCandidatePasses'] FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, 'payloads_')
ORDER BY log_comment;

DROP TABLE t_payloads;
