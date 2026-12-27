-- Tags: no-fasttest, no-old-analyzer, distributed
-- no-old-analyzer: make_distributed_plan requires the analyzer.
--
-- The harness worker cluster (test_cluster_one_shard_two_replicas) is this same server, so the tasks of a distributed
-- plan log their rows of system.query_log here. The coordinator gets the same rows with the final status of each task,
-- and recognizes by the worker's ServerUUID that it was the worker itself, so it does not add them a second time.
-- The coordinator does not send distributed_plan_forward_worker_query_log to the workers: only it reads the setting,
-- and a worker of an older version would refuse a task with a setting it does not know.

DROP TABLE IF EXISTS t_dp_worker_query_log;
CREATE TABLE t_dp_worker_query_log (x UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_dp_worker_query_log SELECT number FROM numbers(10000);

-- The test profile sets a global max_rows_to_group_by; distributed aggregation cannot enforce it
-- once the aggregation is split per bucket and refuses the plan, so pin it to 0.
SELECT sum(x) FROM t_dp_worker_query_log
SETTINGS make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_fallback_to_local_execution = 0,
    distributed_plan_default_shuffle_join_bucket_count = 2, distributed_plan_default_reader_bucket_count = 2,
    distributed_plan_max_rows_to_broadcast = 0, max_rows_to_group_by = 0,
    distributed_plan_forward_worker_query_log = 1, log_queries = 1, log_query_settings = 1,
    log_comment = '06297_distributed_plan_worker_query_log_on_own_worker';

SYSTEM FLUSH LOGS query_log;

WITH (
    SELECT query_id FROM system.query_log
    WHERE current_database = currentDatabase() AND log_comment = '06297_distributed_plan_worker_query_log_on_own_worker'
        AND is_initial_query AND type = 'QueryFinish' AND event_date >= yesterday()
) AS initiator_query_id
SELECT
    -- The tasks ran and logged their rows.
    countDistinct(query_id) > 0,
    -- Each task has one row of each type, not a second copy from its status.
    count() = uniqExact(query_id, type),
    -- Every task has a start row and a finish row.
    countIf(type = 'QueryStart') = countIf(type = 'QueryFinish'),
    -- The tasks did not get the coordinator's setting.
    countIf(mapContains(Settings, 'distributed_plan_forward_worker_query_log'))
FROM system.query_log
WHERE initial_query_id = initiator_query_id AND NOT is_initial_query AND event_date >= yesterday();

DROP TABLE t_dp_worker_query_log;
