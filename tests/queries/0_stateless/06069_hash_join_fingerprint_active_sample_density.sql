SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1, max_insert_threads = 1;
SET max_block_size = 65536, preferred_block_size_bytes = 0, use_query_cache = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_convert_join_to_in = 0;
SET query_plan_join_shard_by_pk_ranges = 0, query_plan_read_in_order_through_join = 0;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, experimental_join_fingerprint_mode = 4;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_active_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_active_probe (miss_k UInt64, hit_k UInt64) ENGINE = Memory;
INSERT INTO fp_active_build SELECT intHash64(number), number FROM numbers(65536);
-- Both probes start with one block of distinct misses. Subsequent 128-row blocks either keep missing or all match.
INSERT INTO fp_active_probe SELECT intHash64(65536 + number), intHash64(65536 + number) FROM numbers(65536);
INSERT INTO fp_active_probe SELECT intHash64(131072 + number), intHash64(number % 65536) FROM numbers(2097152) SETTINGS max_block_size = 128;

SELECT count(), sum(b.v) > 0 FROM fp_active_probe AS p ALL INNER JOIN fp_active_build AS b ON p.miss_k = b.k
SETTINGS log_comment = '06069_misses';
SELECT count(), sum(b.v) > 0 FROM fp_active_probe AS p ALL INNER JOIN fp_active_build AS b ON p.hit_k = b.k
SETTINGS log_comment = '06069_hits';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm,
    ProfileEvents['HashJoinAutoFingerprintSampleRows'] - ProfileEvents['HashJoinAutoFingerprintInitialSampleRows'] AS monitored
SELECT log_comment,
       ProfileEvents['HashJoinAutoFingerprintSelected'] = arm,
       ProfileEvents['HashJoinAutoFingerprintDisabled'] = (arm AND log_comment = '06069_hits'),
       if(arm, monitored BETWEEN 1 AND 2097152 / 512, monitored = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06069_hits', '06069_misses')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_active_probe;
DROP TABLE fp_active_build;
