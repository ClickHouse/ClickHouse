SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'serial';
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, experimental_join_fingerprint_mode = 4;
SET log_queries = 1, log_profile_events = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_cache_build;
DROP TABLE IF EXISTS fp_cache_probe;
CREATE TABLE fp_cache_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_cache_probe (repeated UInt64, dispersed UInt64) ENGINE = Memory;
INSERT INTO fp_cache_build SELECT intHash64(number), number FROM numbers(1024);
INSERT INTO fp_cache_probe SELECT intHash64(1024 + number % 8192), intHash64(1024 + number) FROM numbers(262144);

SELECT count(), sum(b.v) FROM fp_cache_probe AS p ALL INNER JOIN fp_cache_build AS b ON p.repeated = b.k
SETTINGS log_comment = '05909_repeated';
SELECT count(), sum(b.v) FROM fp_cache_probe AS p ALL INNER JOIN fp_cache_build AS b ON p.dispersed = b.k
SETTINGS log_comment = '05909_dispersed';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm,
     ProfileEvents['HashJoinAutoFingerprintInitialSampleRows'] AS sampled,
     ProfileEvents['HashJoinAutoFingerprintInitialDistinctKeys'] AS distinct_keys
SELECT log_comment, sampled = if(is_arm, 4096, 0),
       multiIf(NOT is_arm, distinct_keys = 0, log_comment = '05909_dispersed', distinct_keys = sampled,
           distinct_keys * 2 > sampled AND distinct_keys * 8 <= sampled * 7),
       ProfileEvents['HashJoinFingerprintTables'] = (is_arm AND log_comment = '05909_dispersed')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05909_dispersed', '05909_repeated')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_cache_probe;
DROP TABLE fp_cache_build;
