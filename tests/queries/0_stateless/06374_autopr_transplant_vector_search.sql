-- Tags: no-fasttest
-- no-fasttest: the vector similarity index is not in the fast test build

-- Automatic parallel replicas hand the index analysis of every read of the single-node plan to its counterpart in the
-- plan with parallel replicas. A vector search that reads `_distance` instead of the vector takes the distances from
-- the analysis. Here the primary key condition keeps the vector index from being used in the single-node plan only, so
-- its analysis has no distances, and the read of the other plan must not be handed it.

DROP TABLE IF EXISTS t_autopr_vector_inner;
DROP TABLE IF EXISTS t_autopr_vector;

CREATE TABLE t_autopr_vector_inner (s String) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 128;
CREATE TABLE t_autopr_vector (k String, j String, v Array(Float32), INDEX vx v TYPE vector_similarity('hnsw', 'L2Distance', 2))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;

INSERT INTO t_autopr_vector_inner SELECT leftPad(toString(number), 6, '0') FROM numbers(100000);
-- Few rows: building the vector index is slow in sanitizer builds.
INSERT INTO t_autopr_vector SELECT leftPad(toString(number), 6, '0'), leftPad(toString(99999 - number), 6, '0'), [number, number + 1]
FROM numbers(1000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0, parallel_replicas_min_number_of_rows_per_replica = 0,
    serialize_query_plan = 0, max_threads = 1, max_rows_to_read = 0;
SET merge_tree_min_bytes_per_task_for_remote_reading = 1024;
SET automatic_parallel_replicas_undecided_retry_after_executions = 0;
SET query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
-- Without rescoring the read takes `_distance` from the vector index.
SET vector_search_with_rescoring = 0, parallel_replicas_plan_based = 1;

-- The first query collects statistics, the second reaches the decision. Both return the three nearest vectors.
SELECT o.k, round(o.d, 4) FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_vector_inner GROUP BY p) AS a
JOIN (SELECT k, j, L2Distance(v, [100.2, 101.2]) AS d FROM t_autopr_vector WHERE k < '0005' ORDER BY d LIMIT 3) AS o
ON a.p = substring(o.j, 1, 2) ORDER BY o.d, o.k
SETTINGS log_comment = 'vector_1';
SELECT o.k, round(o.d, 4) FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_vector_inner GROUP BY p) AS a
JOIN (SELECT k, j, L2Distance(v, [100.2, 101.2]) AS d FROM t_autopr_vector WHERE k < '0005' ORDER BY d LIMIT 3) AS o
ON a.p = substring(o.j, 1, 2) ORDER BY o.d, o.k
SETTINGS log_comment = 'vector_2';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
    ProfileEvents['AutoParallelReplicasApplied'] AS applied,
    ProfileEvents['AutoParallelReplicasPlansNotComparable'] > 0 AS not_comparable
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment = 'vector_2'
  AND query_id = initial_query_id;

DROP TABLE t_autopr_vector_inner;
DROP TABLE t_autopr_vector;
