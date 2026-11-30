SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, grace_hash_join_max_buckets = 2;
SET max_bytes_before_external_join = 67108864, max_bytes_ratio_before_external_join = 0, legacy_join_size_limits_trigger_spilling = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0, use_query_cache = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

-- Hash each input into two nonempty partitions. One stays in memory and one goes to disk.
-- Their first probe blocks contain enough distinct misses to pay for each small local index.
DROP TABLE IF EXISTS fp_grace_probe;
DROP TABLE IF EXISTS fp_grace_build;
CREATE TABLE fp_grace_probe (k UInt64) ENGINE = Memory;
CREATE TABLE fp_grace_build (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO fp_grace_probe SELECT intHash64(if(number = 262143, 4, 2 * number + 1)) FROM numbers(262144);
INSERT INTO fp_grace_build SELECT intHash64(2 * number), number + 1 FROM numbers(2048);

SELECT count(), sum(b.v) FROM fp_grace_probe AS p ALL INNER JOIN fp_grace_build AS b USING (k)
SETTINGS experimental_join_fingerprint_mode = 0, log_comment = '05903_ordinary';

SELECT count(), sum(b.v) FROM fp_grace_probe AS p ALL INNER JOIN fp_grace_build AS b USING (k)
SETTINGS experimental_join_fingerprint_mode = 4, log_comment = '05903_auto';

-- The query still has many probe rows, but splitting every input block leaves too few local lookups.
SELECT count(), sum(b.v)
FROM (SELECT intHash64(if(number = 262143, 4, 2 * number + 1)) AS k FROM numbers(262144)) AS p
ALL INNER JOIN fp_grace_build AS b USING (k)
SETTINGS experimental_join_fingerprint_mode = 4, max_block_size = 1024, log_comment = '05903_small_blocks';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm
SELECT log_comment,
       ProfileEvents['ExternalJoinCompressedBytes'] > 0,
       ProfileEvents['HashJoinAutoFingerprintProbeEstimate'] = 0,
       ProfileEvents['HashJoinAutoFingerprintSelected'] = if(is_arm AND log_comment = '05903_auto', 2, 0),
       ProfileEvents['HashJoinFingerprintTables'] = if(is_arm AND log_comment = '05903_auto', 2, 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05903_auto', '05903_ordinary', '05903_small_blocks')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;
DROP TABLE fp_grace_probe;
DROP TABLE fp_grace_build;
