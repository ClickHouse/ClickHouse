-- A `distributed_plan_worker_cluster` that names no cluster under `stateless_worker_client.clusters`
-- is the tenant's own misconfiguration.

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_fallback_to_local_execution = 0;
-- The CI profile's nonzero `max_rows_to_group_by` would reject the aggregation before the worker cluster is resolved.
SET max_rows_to_group_by = 0;

DROP TABLE IF EXISTS t_05839_worker_cluster_misconfigured;
CREATE TABLE t_05839_worker_cluster_misconfigured (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_05839_worker_cluster_misconfigured SELECT number FROM numbers(10);

SELECT sum(k) FROM t_05839_worker_cluster_misconfigured
SETTINGS make_distributed_plan = 1, distributed_plan_worker_cluster = 'nonexistent_05839_cluster'; -- { serverError SW_TENANT_MISCONFIGURED }

DROP TABLE t_05839_worker_cluster_misconfigured;
