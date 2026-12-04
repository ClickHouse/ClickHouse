-- Automatic parallel replicas hand the index analysis of the single-node plan to the plan with parallel replicas when
-- the two match. The statistics keys leave out a constant value over 1 KiB, so the plans must be matched on keys that
-- take it: the plan with parallel replicas is built with another `automatic_parallel_replicas_mode`, so the cutoff
-- below differs between the plans. With `optimize_const_name_size = -1` the plan with parallel replicas keeps the
-- constant as it is rather than reading it through `__getScalar`, which would tell the plans apart on its own.

-- The reads here are too small to occupy the threads of several replicas (by bytes or by marks), and the test is
-- about what happens once the cost model switches the query.
SET automatic_parallel_replicas_ignore_thresholds = 1;

DROP TABLE IF EXISTS t_autopr_large_constant;
CREATE TABLE t_autopr_large_constant (s String) ENGINE = MergeTree ORDER BY s
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t_autopr_large_constant SELECT leftPad(toString(number), 7, '0') FROM numbers(1000000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, max_parallel_replicas = 3, automatic_parallel_replicas_mode = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    automatic_parallel_replicas_min_bytes_per_replica = 1, merge_tree_min_bytes_per_task_for_remote_reading = 1,
    max_threads = 16, max_threads_min_free_memory_per_thread = 0, use_query_condition_cache = 0, serialize_query_plan = 0,
    enable_shared_storage_snapshot_in_query = 1, optimize_use_implicit_projections = 0, optimize_const_name_size = -1;

-- The first run collects the statistics, the second decides on them.
SELECT count() FROM t_autopr_large_constant
WHERE s > concat('0', repeat(toString(8 - getSetting('automatic_parallel_replicas_mode')), 2000))
SETTINGS log_comment = 'large_constant_1';
SELECT count() FROM t_autopr_large_constant
WHERE s > concat('0', repeat(toString(8 - getSetting('automatic_parallel_replicas_mode')), 2000))
SETTINGS log_comment = 'large_constant_2';

-- Such a constant is identified by the column holding it rather than by its value, and the two analyses of a query
-- share the result of a scalar subquery: the plans match and the optimization applies.
SELECT count() FROM t_autopr_large_constant WHERE s > (SELECT concat('0', repeat('7', 2000)))
SETTINGS log_comment = 'large_scalar_1';
SELECT count() FROM t_autopr_large_constant WHERE s > (SELECT concat('0', repeat('7', 2000)))
SETTINGS log_comment = 'large_scalar_2';

-- A lambda is identified by its body as well. `getSetting` is folded into the body, so the body is
-- `toInt64(length(x))` in the single-node plan and `-toInt64(length(x))` in the plan with parallel replicas, which is
-- built with another `automatic_parallel_replicas_mode`: the plans must not match.
SELECT sum(arraySum(arrayMap(x -> if(getSetting('automatic_parallel_replicas_mode'), toInt64(length(x)), -toInt64(length(x))), [s])))
FROM t_autopr_large_constant
SETTINGS log_comment = 'large_lambda_1';
SELECT sum(arraySum(arrayMap(x -> if(getSetting('automatic_parallel_replicas_mode'), toInt64(length(x)), -toInt64(length(x))), [s])))
FROM t_autopr_large_constant
SETTINGS log_comment = 'large_lambda_2';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
       ProfileEvents['AutoParallelReplicasApplied'] AS applied,
       ProfileEvents['AutoParallelReplicasPlansNotComparable'] AS not_comparable
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  -- `large_` cannot collide with the comment the test harness sets, which starts with the test name
  AND log_comment LIKE 'large_%'
  -- the replicas run sub-queries under the same comment; keep only the initiating query
  AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_autopr_large_constant;
