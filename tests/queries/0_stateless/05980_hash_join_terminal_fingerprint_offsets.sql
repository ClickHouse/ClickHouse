SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'serial';
SET any_join_distinct_right_table_keys = 0, enable_join_fixed_hash_table_conversion = 0, enable_join_runtime_filters = 0;
SET max_threads = 1, max_insert_threads = 1, max_block_size = 8192, preferred_block_size_bytes = 0;
SET max_insert_block_size = 8192, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_join_shard_by_pk_ranges = 0, query_plan_convert_join_to_in = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, experimental_join_fingerprint_mode = 4;
SET use_query_cache = 0, log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_terminal_build;
DROP TABLE IF EXISTS fp_terminal_probe;
CREATE TABLE fp_terminal_build (k32 UInt32, k64 UInt64, v UInt32) ENGINE = Memory;
CREATE TABLE fp_terminal_probe (k32 UInt32, k64 UInt64, seq UInt64) ENGINE = Memory;
INSERT INTO fp_terminal_build SELECT number, number, number FROM numbers(256);

-- The indexed prefix claims the zero cell and key 7. The next block must preserve those flags
-- while claiming keys 8 and 255 through ordinary lookup. Repetitions must produce no further matches.
INSERT INTO fp_terminal_probe
SELECT k, k, number FROM (SELECT number, multiIf(number = 0, 0, number = 1, 7, number + 256) AS k FROM numbers(8192));
INSERT INTO fp_terminal_probe
SELECT k, k, number + 8192 FROM (SELECT number, [0, 7, 8, 255][1 + number % 4] AS k FROM numbers(8192));

SELECT count(), sum(b.v), countIf(p.seq < 8192), sumIf(b.v, p.seq < 8192), countIf(b.v = 0 AND p.seq = 0)
FROM fp_terminal_probe AS p ANY INNER JOIN fp_terminal_build AS b ON p.k32 = b.k32
SETTINGS log_comment = 'fp_terminal_key32';

SELECT count(), sum(b.v), countIf(p.seq < 8192), sumIf(b.v, p.seq < 8192), countIf(b.v = 0 AND p.seq = 0)
FROM fp_terminal_probe AS p ANY INNER JOIN fp_terminal_build AS b ON p.k64 = b.k64
SETTINGS log_comment = 'fp_terminal_key64';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm
SELECT log_comment, ProfileEvents['HashJoinAutoFingerprintSelected'] = is_arm, ProfileEvents['HashJoinAutoFingerprintDisabled'] = is_arm
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('fp_terminal_key32', 'fp_terminal_key64')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_terminal_probe;
DROP TABLE fp_terminal_build;
