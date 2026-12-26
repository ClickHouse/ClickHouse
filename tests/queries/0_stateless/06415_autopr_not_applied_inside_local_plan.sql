-- https://github.com/ClickHouse/ClickHouse/issues/136721
-- The subquery uses parallel replicas on its own, so the plan of the query contains the local plan of the initiator's
-- share. Automatic parallel replicas of the outer query used to consider that local plan too, and to replace it with the
-- plan of the whole query, which failed with `THERE_IS_NO_COLUMN`.

DROP TABLE IF EXISTS t_local_plan;
CREATE TABLE t_local_plan (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 128, min_bytes_for_wide_part = 0;
INSERT INTO t_local_plan SELECT number FROM numbers(1000000);

SET enable_analyzer = 1;
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, merge_tree_min_bytes_per_task_for_remote_reading = 1024;
SET optimize_use_implicit_projections = 0, use_query_condition_cache = 0, serialize_query_plan = 0;
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_plan_based = 0,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0;

-- Collect the statistics which make the cost model favour parallel replicas; the second run uses them.
SELECT sum(id) FROM t_local_plan SETTINGS log_comment = '06415_collect';
SELECT sum(id) FROM t_local_plan SETTINGS log_comment = '06415_adopt';

SELECT * FROM
(
    SELECT sum(id) AS s FROM t_local_plan
    HAVING sum(id) > 0
    SETTINGS automatic_parallel_replicas_mode = 0
)
SETTINGS log_comment = '06415_nested';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AutoParallelReplicasApplied'], ProfileEvents['ParallelReplicasUsedCount'] > 0 FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query AND current_database = currentDatabase() AND event_date >= yesterday()
    AND log_comment IN ('06415_collect', '06415_adopt', '06415_nested')
ORDER BY event_time_microseconds;

DROP TABLE t_local_plan;
