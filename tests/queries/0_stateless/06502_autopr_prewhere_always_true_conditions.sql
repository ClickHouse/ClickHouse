-- The plan with parallel replicas that automatic parallel replicas build to compare with is not analyzed by indexes, so
-- its read would look for always true conditions in the parts that the single-node read pruned, and would move other
-- conditions to PREWHERE: the two plans would not match.

DROP TABLE IF EXISTS t_autopr_always_true;
DROP TABLE IF EXISTS t_autopr_always_true_right;

CREATE TABLE t_autopr_always_true (k UInt64)
ENGINE = MergeTree PARTITION BY intDiv(k, 10) ORDER BY k
SETTINGS auto_statistics_types = '', add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_autopr_always_true SELECT number FROM numbers(30);

CREATE TABLE t_autopr_always_true_right (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_autopr_always_true_right SELECT number, number * 2 FROM numbers(30);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 2,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0, serialize_query_plan = 0;
SET optimize_move_to_prewhere = 1, optimize_skip_always_true_conditions = 1,
    apply_string_filters_during_scan = 0, use_query_condition_cache = 0;

-- Only the part [10, 19] is read, where no condition is always true. Each is in one of the pruned parts.
SELECT sum(k) FROM t_autopr_always_true WHERE k > 12 AND k < 16 SETTINGS log_comment = 'pruned_parts';

-- The parts [10, 19] and [20, 29] are read, and the condition is true in the latter.
SELECT sum(k) FROM t_autopr_always_true WHERE k > 12 SETTINGS log_comment = 'read_part';

-- The plans number the tables of a join differently.
SELECT sum(l.k), sum(r.v) FROM t_autopr_always_true AS l INNER JOIN t_autopr_always_true_right AS r ON l.k = r.k
WHERE l.k > 12 AND l.k < 16 SETTINGS log_comment = 'join';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
       ProfileEvents['AutomaticParallelReplicasProbePlansBuilt'] AS probe_plans_built,
       ProfileEvents['AutoParallelReplicasPlansNotComparable'] AS not_comparable
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('pruned_parts', 'read_part', 'join') AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_autopr_always_true;
DROP TABLE t_autopr_always_true_right;
