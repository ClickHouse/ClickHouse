-- Only the scalar subqueries enable `make_distributed_plan`, and they turn parallel replicas off, while the
-- outer queries have plan-based parallel replicas on. The tasks of the distributed plan must not use parallel
-- replicas: a task reads its own part of the data, so the result would be multiplied by the number of tasks.

DROP TABLE IF EXISTS t_1000;
DROP TABLE IF EXISTS t_1000000;
CREATE TABLE t_1000 (key UInt64) ENGINE = MergeTree ORDER BY key;
CREATE TABLE t_1000000 (key UInt64) ENGINE = MergeTree ORDER BY key;
INSERT INTO t_1000 SELECT number FROM numbers(1000);
INSERT INTO t_1000000 SELECT number FROM numbers(1000000);

SET enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1;
-- The test profile limits the rows to group by, and distributed aggregation does not support that limit.
SET max_rows_to_group_by = 0;
SET distributed_plan_execute_locally = 1, distributed_plan_workers_num = 4;

SELECT 'join, Cascades';
SELECT (
    SELECT count() FROM t_1000 AS x INNER JOIN t_1000000 AS y ON x.key = y.key
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1,
        distributed_plan_workers_num = 4, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
        max_rows_to_group_by = 0, query_plan_optimize_join_order_randomize = 0
);

SELECT 'join, no Cascades';
SELECT (
    SELECT count() FROM t_1000 AS x INNER JOIN t_1000000 AS y ON x.key = y.key
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 0, distributed_plan_execute_locally = 1,
        enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
        max_rows_to_group_by = 0, query_plan_optimize_join_order_randomize = 0
);

SELECT 'aggregation';
SELECT (
    SELECT (count(), sum(key)) FROM t_1000000
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 0, distributed_plan_execute_locally = 1,
        distributed_plan_default_reader_bucket_count = 3, enable_parallel_replicas = 0,
        automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0
);

SELECT 'the distributed plan is the whole query';
SELECT count() FROM t_1000 AS x INNER JOIN t_1000000 AS y ON x.key = y.key
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, query_plan_optimize_join_order_randomize = 0;

SELECT 'aggregation, tasks on workers';
SELECT (
    SELECT (count(), sum(key)) FROM t_1000000
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 0, distributed_plan_execute_locally = 0,
        distributed_plan_default_reader_bucket_count = 3, enable_parallel_replicas = 0,
        automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0
)
SETTINGS distributed_plan_execute_locally = 0, log_comment = '06426_workers';

SYSTEM FLUSH LOGS query_log;
SELECT max(ProfileEvents['DistributedPlanRemoteTasks']) > 1 AS several_tasks_on_workers
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06426_workers' AND type = 'QueryFinish';

DROP TABLE t_1000;
DROP TABLE t_1000000;
