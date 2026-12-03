SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_use_nulls = 0;
SET experimental_join_fingerprint_mode = 4, hash_join_layout = 'serial';
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_convert_join_to_in = 0;
SET query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_rows_in_set_to_optimize_join = 0, max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET log_queries = 1, log_profile_events = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0;

CREATE TABLE fp_stream_probe (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE fp_stream_build (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO fp_stream_probe SELECT 2 * number + 1 FROM numbers(1048576);
INSERT INTO fp_stream_build SELECT 2 * number, number FROM numbers(16384);
CREATE VIEW fp_stream_child AS SELECT p.k AS k, b.v AS v
FROM fp_stream_probe AS p ALL LEFT JOIN fp_stream_build AS b USING (k) SETTINGS join_algorithm = 'hash';

SELECT count(), sum(c.v + r.x) FROM fp_stream_child AS c PASTE JOIN (SELECT 1 AS x) AS r
SETTINGS log_comment = '05986_paste_left';
SELECT count(), sum(c.v + r.x) FROM (SELECT 1 AS x) AS r PASTE JOIN fp_stream_child AS c
SETTINGS log_comment = '05986_paste_right';

-- A left sorting-merge join drains its left input. Its right cursor can stop early.
SELECT count(), sum(c.v + r.x) FROM fp_stream_child AS c
ALL LEFT JOIN (SELECT 1::UInt64 AS k, 1::UInt64 AS x) AS r ON c.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge', log_comment = '05986_merge_preserved';
SELECT count(), sum(c.v + r.x) FROM (SELECT 1::UInt64 AS k, 1::UInt64 AS x) AS r
ALL LEFT JOIN fp_stream_child AS c ON c.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge', log_comment = '05986_merge_unpreserved';

SELECT count(), sum(c.v + r.x + s.y) FROM fp_stream_child AS c
ALL INNER JOIN (SELECT 1::UInt64 AS k, 1::UInt64 AS x) AS r USING (k)
ALL INNER JOIN (SELECT 1::UInt64 AS k, 2::UInt64 AS y) AS s USING (k)
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 1, log_comment = '05986_multiway';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm,
     is_arm AND log_comment = '05986_merge_preserved' AS expect_full_probe,
     ProfileEvents['HashJoinAutoFingerprintInitialSampleRows'] AS sampled,
     ProfileEvents['HashJoinAutoFingerprintSelected'] > 0 AS selected
SELECT log_comment, ProfileEvents['HashJoinAutoFingerprintCandidates'] > 0,
       (ProfileEvents['HashJoinAutoFingerprintProbeEstimate'] > 0) = expect_full_probe,
       -- A preserved input has a full estimate even when its first block is too short for admission.
       if(expect_full_probe, sampled > 0 AND selected = (sampled >= 4096), NOT selected)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05986_paste_left', '05986_paste_right', '05986_merge_preserved', '05986_merge_unpreserved', '05986_multiway')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP VIEW fp_stream_child;
DROP TABLE fp_stream_build;
DROP TABLE fp_stream_probe;
