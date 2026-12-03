SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_use_nulls = 0;
SET experimental_join_fingerprint_mode = 4, hash_join_layout = 'serial';
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_convert_join_to_in = 0;
SET query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_rows_in_set_to_optimize_join = 0, max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET max_rows_in_join = 0, max_bytes_in_join = 0;
SET log_queries = 1, log_profile_events = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0;

CREATE TABLE fp_child_probe (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE fp_child_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_parent_lookup (k UInt64, x UInt64) ENGINE = Join(ANY, INNER, k);
CREATE TABLE fp_parent_bounds (lo UInt64, hi UInt64) ENGINE = Memory;
INSERT INTO fp_child_probe SELECT 2 * number + 1 FROM numbers(1048576);
INSERT INTO fp_child_build SELECT 2 * number, number FROM numbers(16384);
INSERT INTO fp_parent_bounds VALUES (0, 0);
CREATE VIEW fp_inner_input AS SELECT p.k AS k, b.v AS v
FROM fp_child_probe AS p ALL LEFT JOIN fp_child_build AS b USING (k) SETTINGS join_algorithm = 'hash';

SELECT count(), sum(c.v + e.x) FROM fp_inner_input AS c ANY INNER JOIN fp_parent_lookup AS e USING (k)
SETTINGS log_comment = '05988_filled_empty';
INSERT INTO fp_parent_lookup VALUES (1, 7);
SELECT count(), sum(c.v + e.x) FROM fp_inner_input AS c ANY INNER JOIN fp_parent_lookup AS e USING (k)
SETTINGS log_comment = '05988_filled_nonempty';

SET join_algorithm = 'hash,inequality', join_overflow_mode = 'break';
SELECT count() FROM fp_inner_input AS c ALL INNER JOIN fp_parent_bounds AS r ON c.k > r.lo AND c.v < r.hi
SETTINGS max_rows_in_join = 32768, log_comment = '05988_capped_left';
SELECT count() FROM fp_parent_bounds AS r ALL INNER JOIN fp_inner_input AS c ON c.k > r.lo AND c.v < r.hi
SETTINGS max_rows_in_join = 32768, log_comment = '05988_capped_right';
SELECT count() FROM fp_inner_input AS c ALL INNER JOIN fp_parent_bounds AS r ON c.k > r.lo AND c.v < r.hi
SETTINGS log_comment = '05988_uncapped';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm,
     is_arm AND log_comment IN ('05988_filled_nonempty', '05988_uncapped') AS expect_full_probe,
     ProfileEvents['HashJoinAutoFingerprintInitialSampleRows'] AS sampled,
     ProfileEvents['HashJoinAutoFingerprintSelected'] > 0 AS selected
SELECT log_comment, ProfileEvents['HashJoinAutoFingerprintCandidates'] > 0,
       (ProfileEvents['HashJoinAutoFingerprintProbeEstimate'] > 0) = expect_full_probe,
       -- A preserved input has a full estimate even when its first block is too short for admission.
       if(expect_full_probe, sampled > 0 AND selected = (sampled >= 4096), NOT selected)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05988_capped_left', '05988_capped_right', '05988_filled_empty', '05988_filled_nonempty', '05988_uncapped')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP VIEW fp_inner_input;
DROP TABLE fp_parent_bounds;
DROP TABLE fp_parent_lookup;
DROP TABLE fp_child_build;
DROP TABLE fp_child_probe;
