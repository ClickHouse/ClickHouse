SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', experimental_join_fingerprint_mode = 4, join_use_nulls = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, max_insert_block_size = 65536;
SET max_bytes_in_join = 0, max_rows_in_join = 32768, join_overflow_mode = 'break';
SET max_bytes_in_set = 0, max_rows_in_set = 16384, set_overflow_mode = 'break';
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_short_probe (id UInt64, k UInt64) ENGINE = Memory;
CREATE TABLE fp_short_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_short_empty (s String) ENGINE = Memory;
CREATE TABLE fp_short_one (s String) ENGINE = Memory;
INSERT INTO fp_short_probe SELECT number, 2 * number + 1 FROM numbers(1048576);
INSERT INTO fp_short_build SELECT 2 * number, number FROM numbers(16384);
INSERT INTO fp_short_one VALUES ('z');
CREATE VIEW fp_short_child AS SELECT toString((p.id + b.v) % 65536) AS s FROM fp_short_probe AS p ALL LEFT JOIN fp_short_build AS b USING (k);

SELECT count() FROM (SELECT s FROM fp_short_child INTERSECT ALL SELECT s FROM fp_short_empty)
SETTINGS log_comment = '05983_intersect_left';
SELECT count() FROM (SELECT s FROM fp_short_child EXCEPT ALL SELECT s FROM fp_short_empty)
SETTINGS log_comment = '05983_except_left';
-- A nonempty left input makes the right-side join execute. Its budget must still allow for an empty left input.
SELECT count() FROM (SELECT s FROM fp_short_one EXCEPT ALL SELECT s FROM fp_short_child)
SETTINGS log_comment = '05983_except_right';

SELECT count() FROM fp_short_one AS l ALL LEFT JOIN fp_short_child AS c ON l.s < c.s
SETTINGS log_comment = '05983_nested_build_break';
SELECT count() FROM fp_short_one AS l ALL LEFT JOIN fp_short_child AS c ON l.s < c.s
SETTINGS max_rows_in_join = 0, log_comment = '05983_nested_build_uncapped';
SELECT count() FROM fp_short_child AS c ALL LEFT JOIN fp_short_one AS r ON c.s < r.s
SETTINGS log_comment = '05983_nested_probe';

SELECT count() FROM fp_short_one WHERE s IN (SELECT s FROM fp_short_child)
SETTINGS log_comment = '05983_set_break';
SELECT count() FROM fp_short_one WHERE s IN (SELECT s FROM fp_short_child)
SETTINGS max_rows_in_set = 0, log_comment = '05983_set_uncapped';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm,
     is_arm AND log_comment IN ('05983_except_left', '05983_nested_build_uncapped', '05983_nested_probe', '05983_set_uncapped') AS expect_estimate
SELECT log_comment, ProfileEvents['HashJoinAutoFingerprintCandidates'] > 0,
       (ProfileEvents['HashJoinAutoFingerprintProbeEstimate'] > 0) = expect_estimate,
       (ProfileEvents['HashJoinAutoFingerprintSelected'] > 0) = expect_estimate
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05983_intersect_left', '05983_except_left', '05983_except_right',
                      '05983_nested_build_break', '05983_nested_build_uncapped', '05983_nested_probe',
                      '05983_set_break', '05983_set_uncapped')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP VIEW fp_short_child;
DROP TABLE fp_short_one;
DROP TABLE fp_short_empty;
DROP TABLE fp_short_build;
DROP TABLE fp_short_probe;
