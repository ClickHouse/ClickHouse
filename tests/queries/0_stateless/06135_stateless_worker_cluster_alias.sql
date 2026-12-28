-- Tags: no-fasttest
-- no-fasttest: the queries are dispatched to the clusters of tests/config/config.d/distributed_query.xml.

-- `distributed_plan_worker_cluster` accepts a cluster's `alias` as well as its name. With no fallback
-- to local execution, a value that matched no configured cluster is rejected, so each query below
-- succeeding shows its value resolved to one.

SET ast_fuzzer_runs = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 0, distributed_plan_fallback_to_local_execution = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0;

DROP TABLE IF EXISTS t_cluster_alias;
CREATE TABLE t_cluster_alias (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_cluster_alias SELECT number FROM numbers(1000);

SELECT 'by name', sum(k) FROM t_cluster_alias SETTINGS distributed_plan_worker_cluster = 'm_cluster';
SELECT 'by alias', sum(k) FROM t_cluster_alias SETTINGS distributed_plan_worker_cluster = 'M';
SELECT 'default', sum(k) FROM t_cluster_alias SETTINGS distributed_plan_worker_cluster = '';
SELECT 'default by alias', sum(k) FROM t_cluster_alias SETTINGS distributed_plan_worker_cluster = 'S';
SELECT 'unknown', sum(k) FROM t_cluster_alias SETTINGS distributed_plan_worker_cluster = 'nonexistent_alias_06135'; -- { serverError NO_ELEMENTS_IN_CONFIG }

DROP TABLE t_cluster_alias;
