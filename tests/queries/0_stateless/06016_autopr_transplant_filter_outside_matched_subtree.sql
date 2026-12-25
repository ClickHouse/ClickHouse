-- The plan with parallel replicas comes from a second analysis of the query, and it takes over the index analysis
-- of the single-node plan for every read. The two plans are matched only on the subtree the replicas execute, so the
-- conditions of a read outside it have to be compared on their own. Here it is the other input of the `JOIN`, read
-- by the initiator: when the two analyses fold its filter to different constants, the ranges selected for one
-- constant must not be read under the filter with the other.

DROP TABLE IF EXISTS t_autopr_filter_inner;
DROP TABLE IF EXISTS t_autopr_filter_outer;

CREATE TABLE t_autopr_filter_inner (s String) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 128;
CREATE TABLE t_autopr_filter_outer (k String, j String, x UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;

INSERT INTO t_autopr_filter_inner SELECT leftPad(toString(number), 6, '0') FROM numbers(100000);
INSERT INTO t_autopr_filter_outer SELECT leftPad(toString(number), 6, '0'), leftPad(toString(99999 - number), 6, '0'), number
FROM numbers(100000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0, parallel_replicas_min_number_of_rows_per_replica = 0,
    serialize_query_plan = 0, max_threads = 1, max_rows_to_read = 0;
-- The cost model caps the reading threads at one per `merge_tree_min_bytes_per_task_for_remote_reading` read.
SET merge_tree_min_bytes_per_task_for_remote_reading = 1024;
-- Every execution builds the plan with parallel replicas, also after one that declined it.
SET automatic_parallel_replicas_undecided_retry_after_executions = 0;
-- The two plans are to plan the join alike, or the subtree the replicas execute is not found in the single-node plan.
SET query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;

-- The first query of each group collects statistics, the second reaches the decision.

-- The same constant in both analyses: the plan is adopted.
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE o.k < '05'
SETTINGS log_comment = 'same_1';
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE o.k < '05'
SETTINGS log_comment = 'same_2';

-- A constant computed from a setting: the result is 50000 whether or not the two analyses see the same value.
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE o.k < concat('0', toString(6 - getSetting('automatic_parallel_replicas_mode')))
SETTINGS log_comment = 'setting_1';
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE o.k < concat('0', toString(6 - getSetting('automatic_parallel_replicas_mode')))
SETTINGS log_comment = 'setting_2';

-- A condition only one analysis has, on a column only that condition reads: the result is 50000 either way. The other
-- read must not be handed an analysis made without the condition, which does not even read the column.
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE if(getSetting('automatic_parallel_replicas_mode') = 1, o.k < '05', o.k < '05' AND o.x < 1000000)
SETTINGS log_comment = 'extra_1';
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE if(getSetting('automatic_parallel_replicas_mode') = 1, o.k < '05', o.k < '05' AND o.x < 1000000)
SETTINGS log_comment = 'extra_2';

-- The same, with the condition on both inputs of the `JOIN`: it stays above the `JOIN`, so the conditions of the read
-- are the same in both plans, but only one of them reads the column.
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE if(getSetting('automatic_parallel_replicas_mode') = 1, o.k < '05', o.k < '05' AND o.x + a.c < 1000000)
SETTINGS log_comment = 'above_join_1';
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE if(getSetting('automatic_parallel_replicas_mode') = 1, o.k < '05', o.k < '05' AND o.x + a.c < 1000000)
SETTINGS log_comment = 'above_join_2';

-- A constant over 1 KiB, which each analysis computes on its own: the values are equal, so the plan is adopted.
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE o.k < concat('05', repeat('0', 3000))
SETTINGS log_comment = 'large_1';
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE o.k < concat('05', repeat('0', 3000))
SETTINGS log_comment = 'large_2';

-- `generateRandomStructure` is not deterministic even within a query, so every analysis folds it to a value of its
-- own. Whichever key the filter selects, exactly one row has it. The keys of the two analyses can coincide, so the
-- filter also compares `j` with a whole structure: no row has it, and two structures almost never coincide.
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE o.k = concat('0', toString(10000 + cityHash64(generateRandomStructure()) % 90000)) AND o.j != generateRandomStructure()
SETTINGS log_comment = 'random_1';
SELECT count() FROM (SELECT substring(s, 1, 2) AS p, count() AS c FROM t_autopr_filter_inner GROUP BY p) AS a
JOIN t_autopr_filter_outer AS o ON a.p = substring(o.j, 1, 2)
WHERE o.k = concat('0', toString(10000 + cityHash64(generateRandomStructure()) % 90000)) AND o.j != generateRandomStructure()
SETTINGS log_comment = 'random_2';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
    ProfileEvents['AutoParallelReplicasApplied'] AS applied,
    ProfileEvents['AutoParallelReplicasPlansNotComparable'] > 0 AS not_comparable
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('same_2', 'large_2', 'random_2')
  AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_autopr_filter_inner;
DROP TABLE t_autopr_filter_outer;
