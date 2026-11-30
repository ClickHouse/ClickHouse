SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'serial';
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0, query_plan_read_in_order_through_join = 0;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET use_query_cache = 0, experimental_join_fingerprint_mode = 4;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_stationary_build;
DROP TABLE IF EXISTS fp_stationary_probe;
CREATE TABLE fp_stationary_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_stationary_probe (k UInt64) ENGINE = Memory;
INSERT INTO fp_stationary_build SELECT number * toUInt64(11400714819323198485), number FROM numbers(131072);
-- A stationary 5/64 of the probes match, with enough distinct misses in every block.
INSERT INTO fp_stationary_probe SELECT if(number % 64 < 5, number % 131072, number + 131072) * toUInt64(11400714819323198485) FROM numbers(4194304);
SELECT count(), sum(v) FROM fp_stationary_probe ALL INNER JOIN fp_stationary_build USING (k)
SETTINGS log_comment = 'fp_stationary_hits';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm
SELECT ProfileEvents['HashJoinAutoFingerprintSelected'] = is_arm,
       (ProfileEvents['HashJoinAutoFingerprintSampleRows'] > ProfileEvents['HashJoinAutoFingerprintInitialSampleRows']) = is_arm,
       ProfileEvents['HashJoinAutoFingerprintDisabled'] = 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'fp_stationary_hits'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE fp_stationary_probe;
DROP TABLE fp_stationary_build;
