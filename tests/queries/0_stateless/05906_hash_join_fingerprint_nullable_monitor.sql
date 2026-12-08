SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'serial';
SET max_threads = 1, max_insert_threads = 1, max_block_size = 8192, preferred_block_size_bytes = 0;
SET max_insert_block_size = 8192, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0, query_plan_optimize_join_order_limit = 1;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET use_query_cache = 0, experimental_join_fingerprint_mode = 4;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_monitor_build;
DROP TABLE IF EXISTS fp_monitor_probe;
CREATE TABLE fp_monitor_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_monitor_probe (seq UInt64, later_misses Nullable(UInt64), later_hits Nullable(UInt64)) ENGINE = Memory;
INSERT INTO fp_monitor_build SELECT number, 1 FROM numbers(512);
-- Each insert supplies one block. Distinct misses justify preparation in both queries.
INSERT INTO fp_monitor_probe SELECT number, number + 512, number + 512 FROM numbers(8192);
-- Only one row in the short block probes the map. Sampling it must not retire the index.
INSERT INTO fp_monitor_probe SELECT 8192 + number, if(number = 0, 0, NULL), if(number = 0, 0, NULL) FROM numbers(128);
INSERT INTO fp_monitor_probe SELECT 8320 + number, 8704 + number, intHash64(number) % 512 FROM numbers(8192);

SELECT count(), sum(p.seq), sum(b.v) FROM fp_monitor_probe AS p ALL INNER JOIN fp_monitor_build AS b ON p.later_misses = b.k
SETTINGS log_comment = 'fp_monitor_sparse_then_misses';
SELECT count(), sum(p.seq), sum(b.v) FROM fp_monitor_probe AS p ALL INNER JOIN fp_monitor_build AS b ON p.later_hits = b.k
SETTINGS log_comment = 'fp_monitor_sparse_then_hits';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm
SELECT log_comment,
       ProfileEvents['HashJoinAutoFingerprintSelected'] = is_arm,
       if(is_arm, ProfileEvents['HashJoinAutoFingerprintSampleRows'] BETWEEN 4096 + 128 AND 4096 + 129, ProfileEvents['HashJoinAutoFingerprintSampleRows'] = 0),
       ProfileEvents['HashJoinAutoFingerprintDisabled'] = (is_arm AND log_comment = 'fp_monitor_sparse_then_hits')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('fp_monitor_sparse_then_hits', 'fp_monitor_sparse_then_misses')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_monitor_probe;
DROP TABLE fp_monitor_build;
