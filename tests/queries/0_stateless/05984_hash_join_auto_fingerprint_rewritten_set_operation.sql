SET enable_parallel_replicas = 0, serialize_query_plan = 0, rewrite_intersect_except_distinct_to_join = 1;
SET join_algorithm = 'hash', hash_join_layout = 'serial', experimental_join_fingerprint_mode = 4;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, max_rows_in_join = 0, max_bytes_in_join = 0;
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, max_insert_block_size = 65536;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_set_probe (id UInt64, k UInt64) ENGINE = Memory;
CREATE TABLE fp_set_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_set_empty (s String) ENGINE = Memory;
CREATE TABLE fp_set_one (s String) ENGINE = Memory;
INSERT INTO fp_set_probe SELECT number, 2 * number + 1 FROM numbers(1048576);
INSERT INTO fp_set_build SELECT 2 * number, number FROM numbers(16384);
INSERT INTO fp_set_one VALUES ('z');
CREATE VIEW fp_set_child AS SELECT toString((p.id + b.v) % 65536) AS s FROM fp_set_probe AS p ALL LEFT JOIN fp_set_build AS b USING (k);

SELECT count() FROM (SELECT s FROM fp_set_child INTERSECT DISTINCT SELECT s FROM fp_set_empty)
SETTINGS log_comment = '05984_intersect_left';
SELECT count() FROM (SELECT s FROM fp_set_one INTERSECT DISTINCT SELECT s FROM fp_set_child)
SETTINGS log_comment = '05984_intersect_right';
SELECT count() FROM (SELECT s FROM fp_set_child EXCEPT DISTINCT SELECT s FROM fp_set_empty)
SETTINGS log_comment = '05984_except_left';
SELECT count() FROM (SELECT s FROM fp_set_one EXCEPT DISTINCT SELECT s FROM fp_set_child)
SETTINGS log_comment = '05984_except_right';

-- With automatic input ordering, the singleton becomes the build side of a right anti join.
SELECT count() FROM (SELECT s FROM fp_set_one EXCEPT DISTINCT SELECT s FROM fp_set_child)
SETTINGS query_plan_join_swap_table = 'auto', log_comment = '05984_except_right_swapped';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm,
     is_arm AND log_comment = '05984_except_left' AS expect_estimate
SELECT log_comment, ProfileEvents['HashJoinAutoFingerprintCandidates'] > 0,
       (ProfileEvents['HashJoinAutoFingerprintProbeEstimate'] > 0) = expect_estimate,
       (ProfileEvents['HashJoinAutoFingerprintSelected'] > 0) = expect_estimate
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05984_intersect_left', '05984_intersect_right', '05984_except_left', '05984_except_right', '05984_except_right_swapped')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP VIEW fp_set_child;
DROP TABLE fp_set_one;
DROP TABLE fp_set_empty;
DROP TABLE fp_set_build;
DROP TABLE fp_set_probe;
