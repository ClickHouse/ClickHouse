SET join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1, max_insert_threads = 1;
SET max_block_size = 65536, preferred_block_size_bytes = 0, join_use_nulls = 0, use_query_cache = 0;
SET enable_parallel_replicas = 0, serialize_query_plan = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET enable_join_key_only_hash_tables = 1, collect_hash_table_stats_during_joins = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_shard_by_pk_ranges = 0, query_plan_read_in_order_through_join = 0, query_plan_convert_join_to_in = 0;
SET max_threads = 1, preferred_block_size_bytes = 0, max_block_size = 65536, join_algorithm = 'hash', hash_join_layout = 'serial';
SET enable_join_runtime_filters = 0;
SET enable_join_runtime_filters_index_analysis = 0;
SET enable_join_fixed_hash_table_conversion = 0, enable_join_key_only_hash_tables = 1, collect_hash_table_stats_during_joins = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1;
SET query_plan_optimize_join_order_randomize = 0, query_plan_join_shard_by_pk_ranges = 0, query_plan_read_in_order_through_join = 0, query_plan_convert_join_to_in = 0, join_use_nulls = 0, use_query_cache = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';
DROP TABLE IF EXISTS fp_filter_probe;
DROP TABLE IF EXISTS fp_filter_build;
CREATE TABLE fp_filter_build (k UInt64, y UInt64) ENGINE = Memory;
CREATE TABLE fp_filter_probe (k UInt64, x UInt64) ENGINE = Memory;
INSERT INTO fp_filter_build SELECT intHash64(number), number % 2 FROM numbers(16384);
INSERT INTO fp_filter_build VALUES (0, 1);
INSERT INTO fp_filter_probe SELECT intHash64(16384 + number), 2 + number % 2 FROM numbers(65536);
INSERT INTO fp_filter_probe SELECT intHash64(number % 8192), 2 + number % 2 FROM numbers(1048576);
-- After retirement, the filter accepts two rows, including one probing the zero key.
INSERT INTO fp_filter_probe SELECT intHash64(3), 0;
INSERT INTO fp_filter_probe SELECT intHash64(3), 1;
INSERT INTO fp_filter_probe VALUES (0, 0);

SELECT count() FROM fp_filter_probe AS p LEFT SEMI JOIN fp_filter_build AS b ON p.k = b.k AND p.x < b.y
SETTINGS experimental_join_fingerprint_mode = 0, log_comment = 'fp_retired_residual_0';
SELECT count() FROM fp_filter_probe AS p LEFT SEMI JOIN fp_filter_build AS b ON p.k = b.k AND p.x < b.y
SETTINGS experimental_join_fingerprint_mode = 4, log_comment = 'fp_retired_residual_4';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm,
     arm AND log_comment = 'fp_retired_residual_4' AS expected_route
SELECT log_comment, ProfileEvents['HashJoinAutoFingerprintSelected'] = expected_route,
       ProfileEvents['HashJoinAutoFingerprintDisabled'] = expected_route,
       (ProfileEvents['HashJoinAutoFingerprintRetiredFilterDispatches'] > 0) = expected_route
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('fp_retired_residual_0', 'fp_retired_residual_4')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;
DROP TABLE fp_filter_probe;
DROP TABLE fp_filter_build;
