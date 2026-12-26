-- The single-node plan reads `address` and `comment` of `t_lazy_dim` lazily, after the join and the limit. The plan with
-- parallel replicas does not, as lazy materialization over a join is off there. It takes the index analysis of the
-- single-node read, but has to read its own columns; it used to fail with `THERE_IS_NO_COLUMN`.

DROP TABLE IF EXISTS t_lazy_fact;
DROP TABLE IF EXISTS t_lazy_dim;

CREATE TABLE t_lazy_fact (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v
    SETTINGS index_granularity = 128, min_bytes_for_wide_part = 0;
CREATE TABLE t_lazy_dim (k UInt64, bal UInt64, address String, comment String) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 128, min_bytes_for_wide_part = 0;
INSERT INTO t_lazy_fact SELECT number % 10000, number FROM numbers(1000000);
INSERT INTO t_lazy_dim SELECT number, 10000 - number, 'address ' || number, 'comment ' || number FROM numbers(10000);

SET enable_analyzer = 1;
-- `t_lazy_dim` has to stay on the side of the join that is not distributed.
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_lazy_materialization = 1, query_plan_lazy_materialization_for_join = 1,
    query_plan_max_limit_for_lazy_materialization = 0;
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, merge_tree_min_bytes_per_task_for_remote_reading = 1024;
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_plan_based = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0;

-- The first run collects the statistics, the second one adopts the plan with parallel replicas.
SELECT d.address, d.comment, s FROM (SELECT k, sum(v) AS s FROM t_lazy_fact GROUP BY k) AS f
INNER JOIN t_lazy_dim AS d ON f.k = d.k ORDER BY d.bal LIMIT 3 SETTINGS log_comment = '06414_collect';
SELECT d.address, d.comment, s FROM (SELECT k, sum(v) AS s FROM t_lazy_fact GROUP BY k) AS f
INNER JOIN t_lazy_dim AS d ON f.k = d.k ORDER BY d.bal LIMIT 3 SETTINGS log_comment = '06414_adopt';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- The test needs both: the single-node plan with the lazy read, and the plan with parallel replicas adopted.
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') > 0 FROM
(
    EXPLAIN SELECT d.address, d.comment, s FROM (SELECT k, sum(v) AS s FROM t_lazy_fact GROUP BY k) AS f
    INNER JOIN t_lazy_dim AS d ON f.k = d.k ORDER BY d.bal LIMIT 3
);

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AutoParallelReplicasApplied'] FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query AND current_database = currentDatabase() AND event_date >= yesterday()
    AND log_comment IN ('06414_collect', '06414_adopt')
ORDER BY event_time_microseconds;

DROP TABLE t_lazy_fact;
DROP TABLE t_lazy_dim;
