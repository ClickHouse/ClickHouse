SET enable_parallel_replicas = 0, prefer_localhost_replica = 0, serialize_query_plan = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1, max_block_size = 65536;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, use_query_cache = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0;

DROP VIEW IF EXISTS fp_secondary_view;
CREATE VIEW fp_secondary_view AS
SELECT count() AS n, sum(b.v) AS total
FROM (SELECT intHash64(if(number = 131071, 4, 2 * number + 1)) AS k FROM numbers(131072)) AS p
ALL INNER JOIN (SELECT intHash64(2 * number) AS k, number + 1 AS v FROM numbers(1024)) AS b USING (k);

-- Run the join on a remote connection to this server. The probe block reaching that connection
-- provides enough work to prepare tags even though the initiator supplies no shard-local estimate.
SELECT n, total FROM remote('127.0.0.1', currentDatabase(), fp_secondary_view)
SETTINGS experimental_join_fingerprint_mode = 4, log_comment = '05905_secondary';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT count() = 1,
       sum(ProfileEvents['HashJoinAutoFingerprintProbeEstimate']) = 0,
       (sum(ProfileEvents['HashJoinAutoFingerprintBlockBudget']) > 0) = arm,
       sum(ProfileEvents['HashJoinAutoFingerprintSelected']) = arm
FROM system.query_log
WHERE NOT is_initial_query AND type = 'QueryFinish' AND initial_query_id =
(
    SELECT query_id FROM system.query_log
    WHERE is_initial_query AND type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '05905_secondary'
    ORDER BY event_time_microseconds DESC LIMIT 1
)
AND ProfileEvents['JoinProbeTableRowCount'] > 0;
DROP VIEW fp_secondary_view;
