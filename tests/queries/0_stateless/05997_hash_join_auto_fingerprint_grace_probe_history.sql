SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET max_threads = 1, max_insert_threads = 1, max_block_size = 1048576, preferred_block_size_bytes = 0;
SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET join_algorithm = 'grace_hash', hash_join_layout = 'serial', grace_hash_join_initial_buckets = 2;
SET max_bytes_before_external_join = 268435456, max_bytes_ratio_before_external_join = 0;
SET max_rows_in_join = 0, max_bytes_in_join = 0, experimental_join_fingerprint_mode = 4;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0, enable_hash_join_row_store = 0;
SET collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0;
SET query_plan_convert_join_to_in = 0, use_query_cache = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_grace_build (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO fp_grace_build SELECT intHash64(number), number + 1 FROM numbers(32768);
CREATE TABLE fp_grace_probe (n UInt64, k UInt64) ENGINE = Memory;
-- Both the in-memory bucket and the bucket replayed from disk start with a short block.
INSERT INTO fp_grace_probe SELECT number AS n, intHash64(if(n % 1048576 = 0, intDiv(n, 1048576), n + 65536)) FROM numbers(128);
INSERT INTO fp_grace_probe SELECT number AS n, intHash64(if(n % 1048576 = 0, intDiv(n, 1048576), n + 65536)) FROM numbers(128, 8388480);

SELECT p.n, b.v FROM fp_grace_probe AS p ALL INNER JOIN fp_grace_build AS b USING (k) ORDER BY p.n
SETTINGS join_fingerprint_probe_history_blocks = 0, max_result_rows = 32, result_overflow_mode = 'break', log_comment = '05997_off';
SELECT p.n, b.v FROM fp_grace_probe AS p ALL INNER JOIN fp_grace_build AS b USING (k) ORDER BY p.n
SETTINGS join_fingerprint_probe_history_blocks = 4, max_result_rows = 32, result_overflow_mode = 'break', log_comment = '05997_retry';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm,
     if(arm AND log_comment = '05997_retry', 2, 0) AS expected
SELECT log_comment, ProfileEvents['ExternalJoinWritePart'] > 0,
       ProfileEvents['HashJoinAutoFingerprintCandidates'] = 2,
       ProfileEvents['HashJoinAutoFingerprintLateSelected'] = expected,
       ProfileEvents['HashJoinFingerprintTables'] = expected
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05997_off', '05997_retry')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_grace_probe;
DROP TABLE fp_grace_build;
