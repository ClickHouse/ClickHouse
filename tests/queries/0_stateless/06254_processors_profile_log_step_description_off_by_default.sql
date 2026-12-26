-- `system.processors_profile_log.plan_step_description` is empty unless the server setting
-- `store_plan_step_description_in_processors_profile_log` is enabled, and it is not in the test configuration.
-- With parallel replicas, the step that reads from the replicas describes itself with the query sent to them.

DROP TABLE IF EXISTS t_step_description;
CREATE TABLE t_step_description (id UInt32, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_step_description VALUES (1, 'a'), (2, 'b');

SELECT count() FROM t_step_description WHERE s != 'value_06254'
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    automatic_parallel_replicas_mode = 0, parallel_replicas_plan_based = 0,
    log_processors_profiles = 1, log_comment = '06254_parallel_replicas' FORMAT Null;

SYSTEM FLUSH LOGS query_log, processors_profile_log;

SELECT
    -- Parallel replicas were used, and the step that reads from the replicas is logged.
    any(q.ProfileEvents['ParallelReplicasQueryCount'] > 0),
    countIf(p.plan_step_name = 'ReadFromRemoteParallelReplicas') > 0,
    -- No row of the query has a step description.
    countIf(p.plan_step_description != '')
FROM system.query_log AS q
INNER JOIN system.processors_profile_log AS p ON p.initial_query_id = q.query_id
WHERE q.current_database = currentDatabase() AND q.event_date >= yesterday() AND q.event_time >= now() - INTERVAL 10 MINUTE
    AND q.type = 'QueryFinish' AND q.is_initial_query AND q.log_comment = '06254_parallel_replicas'
    AND p.event_date >= yesterday() AND p.event_time >= now() - INTERVAL 10 MINUTE
SETTINGS enable_parallel_replicas = 0;

DROP TABLE t_step_description;
