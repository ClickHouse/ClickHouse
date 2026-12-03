SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'auto', hash_join_layout = 'serial', experimental_join_fingerprint_mode = 4;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET use_query_cache = 0, aggregate_functions_null_for_empty = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_path_probe;
DROP TABLE IF EXISTS fp_path_build;
CREATE TABLE fp_path_probe (k UInt64, flag UInt8) ENGINE = Memory;
CREATE TABLE fp_path_build (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO fp_path_build SELECT number, number + 1 FROM numbers(131072);
INSERT INTO fp_path_probe SELECT if(number = 1048575, 4, number + 1048576), number % 2 FROM numbers(1048576);

-- A predicate on the build input of the retained `JoinSwitcher` leaves every probe intact.
SELECT count(), sum(b.v) FROM fp_path_probe AS p
ALL INNER JOIN (SELECT * FROM fp_path_build WHERE v % 2 = 1) AS b USING (k)
SETTINGS log_comment = '05901_build_filter';

-- A filter on the probe itself makes the original storage count unusable.
SELECT count(), sum(b.v) FROM (SELECT k FROM fp_path_probe WHERE flag = 1) AS p
ALL INNER JOIN fp_path_build AS b USING (k)
SETTINGS log_comment = '05901_probe_filter';

-- A result cap can stop the retained hash join before exhausting its input.
SELECT p.k FROM fp_path_probe AS p ALL INNER JOIN fp_path_build AS b USING (k)
LIMIT 1 SETTINGS log_comment = '05901_limit';

-- `partial_merge` cannot perform a left anti join, so `auto` constructs a plain hash join.
SELECT count() FROM fp_path_probe AS p LEFT ANTI JOIN fp_path_build AS b USING (k)
SETTINGS log_comment = '05901_anti';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm
SELECT log_comment,
       ProfileEvents['HashJoinAutoFingerprintCandidates'] = 1,
       ProfileEvents['HashJoinAutoFingerprintProbeEstimate'] = if(is_arm AND log_comment IN ('05901_build_filter', '05901_anti'), 1048576, 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05901_anti', '05901_build_filter', '05901_limit', '05901_probe_filter')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_path_probe;
DROP TABLE fp_path_build;
