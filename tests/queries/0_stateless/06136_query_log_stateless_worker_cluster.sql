-- Tags: no-fasttest
-- no-fasttest: the queries are dispatched to the clusters of tests/config/config.d/distributed_query.xml.

-- `system.query_log.stateless_worker_cluster` shows the alias of the Stateless Workers cluster that ran
-- the distributed plan, or its name when it has no alias. `DistributedPlanRemoteTasks` in the same row
-- shows that tasks were dispatched to workers.

SET ast_fuzzer_runs = 0;
SET distributed_plan_execute_locally = 0, distributed_plan_fallback_to_local_execution = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0;

DROP TABLE IF EXISTS t_worker_cluster_log;
CREATE TABLE t_worker_cluster_log (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_worker_cluster_log SELECT number FROM numbers(1000);

SELECT sum(k) FROM t_worker_cluster_log
SETTINGS make_distributed_plan = 1, distributed_plan_worker_cluster = '', log_comment = '06136_default' FORMAT Null;
SELECT sum(k) FROM t_worker_cluster_log
SETTINGS make_distributed_plan = 1, distributed_plan_worker_cluster = 'm_cluster', log_comment = '06136_by_name' FORMAT Null;
SELECT sum(k) FROM t_worker_cluster_log
SETTINGS make_distributed_plan = 1, distributed_plan_worker_cluster = 'M', log_comment = '06136_by_alias' FORMAT Null;
SELECT sum(k) FROM t_worker_cluster_log
SETTINGS make_distributed_plan = 1, distributed_plan_worker_cluster = 'plain_cluster', log_comment = '06136_no_alias' FORMAT Null;
SELECT sum(k) FROM t_worker_cluster_log
SETTINGS make_distributed_plan = 0, distributed_plan_worker_cluster = 'm_cluster', log_comment = '06136_plan_disabled' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['DistributedPlanRemoteTasks'] > 0 AS dispatched,
    stateless_worker_cluster
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND query_id = initial_query_id
    AND log_comment IN ('06136_default', '06136_by_name', '06136_by_alias', '06136_no_alias', '06136_plan_disabled')
ORDER BY log_comment;

DROP TABLE t_worker_cluster_log;
