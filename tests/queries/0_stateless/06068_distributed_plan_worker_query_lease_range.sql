-- Tags: no-fasttest
-- no-fasttest: a remote distributed plan needs the stateless worker configuration.

-- The lease of a query on its stateless workers is from 1 s to one day: with a shorter one the coordinator would poll without a
-- pause, and a longer one overflows the expiry time on the worker.

CREATE TABLE t_lease_range (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_lease_range SELECT number FROM numbers(1000);

SET make_distributed_plan = 1, distributed_plan_execute_locally = 0, distributed_plan_fallback_to_local_execution = 0,
    enable_analyzer = 1, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, enable_cascades_optimizer = 0,
    max_rows_to_group_by = 0;

SELECT sum(k) FROM t_lease_range SETTINGS distributed_plan_worker_query_lease_ms = 999; -- { serverError BAD_ARGUMENTS }
SELECT sum(k) FROM t_lease_range SETTINGS distributed_plan_worker_query_lease_ms = 86400001; -- { serverError BAD_ARGUMENTS }
SELECT sum(k) FROM t_lease_range SETTINGS distributed_plan_worker_query_lease_ms = 1000, log_comment = 'lease_min';
SELECT sum(k) FROM t_lease_range SETTINGS distributed_plan_worker_query_lease_ms = 86400000, log_comment = 'lease_max';

-- Both bounds run on the workers.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['DistributedPlanRemoteTasks'] > 0 AS ran_on_workers
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 30 MINUTE AND current_database = currentDatabase()
    AND type = 'QueryFinish' AND log_comment IN ('lease_min', 'lease_max')
ORDER BY log_comment;

DROP TABLE t_lease_range;
