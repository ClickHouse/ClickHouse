SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', experimental_join_fingerprint_mode = 4;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, max_insert_block_size = 65536;
SET max_rows_in_join = 32768, max_bytes_in_join = 0, join_overflow_mode = 'break';
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_limit_probe (id UInt64, k UInt64) ENGINE = Memory;
CREATE TABLE fp_limit_build (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO fp_limit_probe SELECT number, 2 * number + 1 FROM numbers(1048576);
INSERT INTO fp_limit_build SELECT 2 * number, number FROM numbers(16384);
CREATE VIEW fp_limit_child AS SELECT toString(p.id) AS s, b.v AS v FROM fp_limit_probe AS p ALL LEFT JOIN fp_limit_build AS b USING (k);

-- A string key keeps the parent out of the numeric fingerprint counters.
SELECT sum(c.v) FROM (SELECT '0' AS s) AS l ALL INNER JOIN fp_limit_child AS c USING (s)
SETTINGS log_comment = '05982_build_break' FORMAT Null;
SELECT sum(c.v) FROM (SELECT '0' AS s) AS l ALL INNER JOIN fp_limit_child AS c USING (s)
SETTINGS max_rows_in_join = 0, log_comment = '05982_build_uncapped' FORMAT Null;
SELECT sum(c.v) FROM fp_limit_child AS c ALL INNER JOIN (SELECT '0' AS s) AS r USING (s)
SETTINGS log_comment = '05982_probe_break' FORMAT Null;

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm
SELECT log_comment, ProfileEvents['HashJoinAutoFingerprintCandidates'] > 0,
       (ProfileEvents['HashJoinAutoFingerprintProbeEstimate'] > 0) = (is_arm AND log_comment != '05982_build_break'),
       (ProfileEvents['HashJoinAutoFingerprintSelected'] > 0) = (is_arm AND log_comment != '05982_build_break')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05982_build_break', '05982_build_uncapped', '05982_probe_break')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP VIEW fp_limit_child;
DROP TABLE fp_limit_probe;
DROP TABLE fp_limit_build;
