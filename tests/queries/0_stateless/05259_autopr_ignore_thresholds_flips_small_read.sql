-- `automatic_parallel_replicas_ignore_thresholds` is what the `AutoParallelReplicas` stateless jobs
-- rely on to reach the plan rewrite at all: without it a read with fewer tasks than threads on the replicas
-- is turned down before the two plans are compared, and those jobs go back to
-- exercising the probe rather than the switch. Nothing asserted the = 1 branch, so it could stop
-- working while the jobs stayed green - 04035 covers only the = 0 side.
--
-- The comparison divides the read by `max_threads` on one side and by `max_threads * max_parallel_replicas`
-- on the other, which holds only for a read with a task for each of those threads. A small table has no
-- such number of tasks and never switches; with the check ignored the same query does.

DROP TABLE IF EXISTS t_autopr_cap;

-- The granularity is pinned so that the table stays 3 marks, less than one read task.
CREATE TABLE t_autopr_cap (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = '10M';

SET enable_parallel_replicas=1, automatic_parallel_replicas_mode=1, parallel_replicas_local_plan=1,
    parallel_replicas_for_non_replicated_merge_tree=1, max_parallel_replicas=3,
    cluster_for_parallel_replicas='parallel_replicas';

SET enable_analyzer=1;

-- max_block_size is set explicitly to ensure enough blocks will be fed to the statistics collector
SET max_threads=4, max_block_size=128;

-- A threshold set explicitly is not ignored. A byte lets every read through, so that the only threshold left
-- to decide these queries is the task check, which is what the test is about.
SET automatic_parallel_replicas_min_bytes_per_replica=1;

INSERT INTO t_autopr_cap SELECT number, number FROM numbers(20000);

-- Empty cache: this one only collects statistics, so it cannot switch whatever the thresholds say.
SELECT k % 997 AS g, count() FROM t_autopr_cap GROUP BY g ORDER BY g FORMAT Null
    SETTINGS log_comment='05259_query_0_collect', automatic_parallel_replicas_ignore_thresholds=0;

-- Statistics are available now. The table is 3 marks, less than one task, so the plan is left alone.
SELECT k % 997 AS g, count() FROM t_autopr_cap GROUP BY g ORDER BY g FORMAT Null
    SETTINGS log_comment='05259_query_1_cap_applies', automatic_parallel_replicas_ignore_thresholds=0;

-- Same query, same statistics, check ignored: the read is divided by `max_threads` on one side and by
-- `max_threads * max_parallel_replicas` on the other, and the switch happens.
SELECT k % 997 AS g, count() FROM t_autopr_cap GROUP BY g ORDER BY g FORMAT Null
    SETTINGS log_comment='05259_query_2_cap_ignored', automatic_parallel_replicas_ignore_thresholds=1;

SET enable_parallel_replicas=0, automatic_parallel_replicas_mode=0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment AS query, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS switched_to_replicas
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15)))
  AND (current_database = currentDatabase()) AND (log_comment LIKE '05259_query_%') AND (type = 'QueryFinish')
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_autopr_cap;
