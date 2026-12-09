SET enable_parallel_replicas = 0, serialize_query_plan = 0, use_query_cache = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', experimental_join_fingerprint_mode = 4;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0, enable_hash_join_row_store = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0;
SET max_threads = 1, max_insert_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_estimated_build (k UInt64, v UInt32) ENGINE = Memory;
INSERT INTO fp_estimated_build SELECT intHash64(number), number + 7 FROM numbers(16384);
CREATE TABLE fp_estimated_probe (k UInt64) ENGINE = Memory;
-- The planner knows the total row count. The first stored block still supplies too few keys to sample.
INSERT INTO fp_estimated_probe SELECT intHash64(if(number = 0, 0, number + 16384)) FROM numbers(128);
INSERT INTO fp_estimated_probe SELECT intHash64(number + 16384) FROM numbers(128, 2359168);

SELECT count(), sum(b.v) FROM fp_estimated_probe ALL INNER JOIN fp_estimated_build AS b USING (k)
SETTINGS join_fingerprint_probe_history_blocks = 4, log_comment = '06074_short_estimate';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT (ProfileEvents['HashJoinAutoFingerprintProbeEstimate'] > 0) = arm,
       ProfileEvents['HashJoinAutoFingerprintLateSelected'] = arm,
       ProfileEvents['HashJoinFingerprintTables'] = arm
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06074_short_estimate'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE fp_estimated_probe;
DROP TABLE fp_estimated_build;
