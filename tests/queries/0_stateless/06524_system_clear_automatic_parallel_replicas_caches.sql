-- Tags: no-parallel
-- no-parallel: clears server-wide caches that the other tests of automatic parallel replicas rely on.

DROP TABLE IF EXISTS t_clear_autopr;
DROP TABLE IF EXISTS t_clear_autopr_dim;
DROP TABLE IF EXISTS t_clear_autopr_declined;

CREATE TABLE t_clear_autopr (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key;
CREATE TABLE t_clear_autopr_dim (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key;
INSERT INTO t_clear_autopr SELECT number, number % 1000 FROM numbers(100000);
INSERT INTO t_clear_autopr_dim SELECT number, number % 1000 FROM numbers(10000);
CREATE TABLE t_clear_autopr_declined (key UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS default_compression_codec = 'ZSTD(3)', index_granularity = 8192;
INSERT INTO t_clear_autopr_declined SELECT number FROM numbers(100000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0, serialize_query_plan = 0,
    automatic_parallel_replicas_undecided_retry_after_executions = 100;
-- The query condition cache changes the number of rows to read between the runs, which looks like drift of the statistics.
SET use_query_condition_cache = 0;
-- The order of the join, and whether its hash table is measured, must not vary.
SET join_algorithm = 'parallel_hash', collect_hash_table_stats_during_joins = 1, use_hash_table_stats_for_join_reordering = 1,
    query_plan_optimize_join_order_randomize = 0, query_plan_optimize_join_order_limit = 10, query_plan_join_swap_table = 'auto',
    max_threads = 4;

-- The cost model declines this query, see 05257_autopr_rejected_by_cost_model for what that depends on. A query that runs
-- with parallel replicas would not do: it sends the statistics to the replicas, which are this server too, and one of them
-- can store them after the query has finished, and so after the clear.

-- The statistics: the first run collects them, the second decides from them, and after the clear they are collected again.
SELECT repeat('x', 1000) AS s, key FROM t_clear_autopr_declined ORDER BY key FORMAT Null SETTINGS log_comment = 'clear_autopr_statistics_1';
SELECT repeat('x', 1000) AS s, key FROM t_clear_autopr_declined ORDER BY key FORMAT Null SETTINGS log_comment = 'clear_autopr_statistics_2';
SYSTEM CLEAR AUTOMATIC PARALLEL REPLICAS CACHES;
SELECT repeat('x', 1000) AS s, key FROM t_clear_autopr_declined ORDER BY key FORMAT Null SETTINGS log_comment = 'clear_autopr_statistics_3';

-- The undecided queries: the build side of the join is empty, so nothing is measured on its probe side, and there is never
-- a decision. The first two runs build the plan with parallel replicas, the third skips it, and after the clear it is
-- built again.
SELECT d.value, sum(t.value) FROM t_clear_autopr AS t INNER JOIN t_clear_autopr_dim AS d ON d.key = t.key WHERE d.value = 5000
GROUP BY d.value FORMAT Null SETTINGS log_comment = 'clear_autopr_undecided_1';
SELECT d.value, sum(t.value) FROM t_clear_autopr AS t INNER JOIN t_clear_autopr_dim AS d ON d.key = t.key WHERE d.value = 5000
GROUP BY d.value FORMAT Null SETTINGS log_comment = 'clear_autopr_undecided_2';
SELECT d.value, sum(t.value) FROM t_clear_autopr AS t INNER JOIN t_clear_autopr_dim AS d ON d.key = t.key WHERE d.value = 5000
GROUP BY d.value FORMAT Null SETTINGS log_comment = 'clear_autopr_undecided_3';
SYSTEM DROP AUTOMATIC PARALLEL REPLICAS CACHES;
SELECT d.value, sum(t.value) FROM t_clear_autopr AS t INNER JOIN t_clear_autopr_dim AS d ON d.key = t.key WHERE d.value = 5000
GROUP BY d.value FORMAT Null SETTINGS log_comment = 'clear_autopr_undecided_4';

-- The boundary: with a remembered one, the query is declined without building the plan with parallel replicas, as in the
-- second run. After the clear, the third run brings back the statistics but not the boundary, so the fourth decides again,
-- but has to build the plan.
SYSTEM CLEAR AUTOMATIC PARALLEL REPLICAS CACHES;
SELECT repeat('x', 1000) AS s, key FROM t_clear_autopr_declined ORDER BY key FORMAT Null SETTINGS log_comment = 'clear_autopr_boundary_1';
SELECT repeat('x', 1000) AS s, key FROM t_clear_autopr_declined ORDER BY key FORMAT Null SETTINGS log_comment = 'clear_autopr_boundary_2';
SYSTEM CLEAR AUTOMATIC PARALLEL REPLICAS CACHES;
SELECT repeat('x', 1000) AS s, key FROM t_clear_autopr_declined ORDER BY key FORMAT Null SETTINGS log_comment = 'clear_autopr_boundary_3', automatic_parallel_replicas_remember_boundary = 0;
SELECT repeat('x', 1000) AS s, key FROM t_clear_autopr_declined ORDER BY key FORMAT Null SETTINGS log_comment = 'clear_autopr_boundary_4';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

-- The replicas run sub-queries under the same comment; keep only the initiating queries.
SELECT log_comment,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS no_statistics,
       ProfileEvents['AutoParallelReplicasCostModelEvaluated'] AS decided
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment LIKE 'clear_autopr_statistics_%'
  AND query_id = initial_query_id
ORDER BY log_comment;

SELECT log_comment,
       ProfileEvents['AutomaticParallelReplicasProbePlansBuilt'] AS built,
       ProfileEvents['AutoParallelReplicasRetryDeferred'] AS deferred
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment LIKE 'clear_autopr_undecided_%'
  AND query_id = initial_query_id
ORDER BY log_comment;

SELECT log_comment,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS no_statistics,
       ProfileEvents['AutoParallelReplicasRejectedByCostModel'] AS declined,
       ProfileEvents['AutomaticParallelReplicasDecidedWithoutBuildingPlan'] AS declined_without_plan
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment LIKE 'clear_autopr_boundary_%'
  AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_clear_autopr;
DROP TABLE t_clear_autopr_dim;
DROP TABLE t_clear_autopr_declined;
