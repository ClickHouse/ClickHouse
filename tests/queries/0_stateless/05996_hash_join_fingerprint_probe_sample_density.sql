SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1;
SET experimental_join_fingerprint_mode = 4, join_fingerprint_probe_history_blocks = 4;
SET max_block_size = 65536, preferred_block_size_bytes = 0, use_query_cache = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_read_in_order_through_join = 0, enable_join_runtime_filters = 0;
SET enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_density_build (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO fp_density_build SELECT intHash64(number), number FROM numbers(131072);

SELECT count(), sum(b.v)
FROM (SELECT intHash64(131072 + number) AS k FROM numbers(1048576)) AS p
ALL INNER JOIN fp_density_build AS b USING (k)
SETTINGS max_block_size = 128, log_comment = '05996_misses';

-- Each group of 512 source rows contains two all-hit blocks followed by two all-miss blocks.
SELECT count(), sum(b.v) > 0
FROM (SELECT intHash64(if(number % 512 < 256, number % 131072, 131072 + number)) AS k FROM numbers(1048576)) AS p
ALL INNER JOIN fp_density_build AS b USING (k)
SETTINGS max_block_size = 128, log_comment = '05996_alternating';

SYSTEM FLUSH LOGS query_log;
WITH
    (SELECT lower(value) IN ('arm64', 'aarch64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm,
    ProfileEvents['HashJoinAutoFingerprintSampleHits'] AS hits
SELECT
    log_comment,
    ProfileEvents['JoinProbeTableRowCount'] = 1048576,
    ProfileEvents['HashJoinAutoFingerprintSampleRows'] = if(arm, 2048, 0),
    if(arm AND log_comment = '05996_alternating', hits BETWEEN 850 AND 1200, hits = 0),
    ProfileEvents['HashJoinFingerprintTables'] = 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05996_misses', '05996_alternating')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_density_build;
