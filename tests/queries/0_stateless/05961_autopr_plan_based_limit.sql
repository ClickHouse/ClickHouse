-- Automatic parallel replicas collects dataflow statistics for a query with a `LIMIT` under plan-based parallel
-- replicas: the `LIMIT` is shipped with the plan fragment, so the initiator reads the other replicas through a single
-- `ReadFromParallelReplicas`, which matches the single-node plan. Query-based parallel replicas does not support this
-- shape, see 03707_autopr_unsupported_cases. `automatic_parallel_replicas_mode = 2` asks only for the statistics.

SET parallel_replicas_plan_based = 1;
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 2, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'parallel_replicas';

DROP TABLE IF EXISTS t_autopr_limit;
CREATE TABLE t_autopr_limit (number UInt64) ENGINE = MergeTree ORDER BY () AS SELECT * FROM numbers_mt(1e6);

SELECT * FROM t_autopr_limit LIMIT 1 FORMAT Null SETTINGS log_comment = '05961_limit';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0, ProfileEvents['RuntimeDataflowStatisticsOutputBytes'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND type = 'QueryFinish' AND log_comment = '05961_limit';

DROP TABLE t_autopr_limit;
