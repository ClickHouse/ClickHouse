-- `automatic_parallel_replicas_min_bytes_per_replica` = `auto` chooses the threshold automatically:
-- `automatic_parallel_replicas_min_bytes_per_replica_thread` (16 MiB) for each of `max_threads` threads. The same read
-- is distributed with one thread and kept on one replica with two, unless an explicit value overrides the automatic
-- one (0 is no threshold), `automatic_parallel_replicas_ignore_thresholds` ignores it, or less is required for a
-- thread.

DROP TABLE IF EXISTS t_auto_threshold;

-- The read is sized by its compressed bytes. Storing the column uncompressed keeps that size a property of the test:
-- 6 million `UInt64` values are 45.8 MiB, 22.9 MiB for each of two replicas.
CREATE TABLE t_auto_threshold (key UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 8192, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0;

INSERT INTO t_auto_threshold SELECT number FROM numbers(6e6);

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 2, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_ignore_thresholds = 0;
-- The threshold does not size a read while this fault injection is armed.
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

-- The first run of a query collects statistics, the second one decides. The queries differ so that each has its own
-- statistics.

-- One thread: the threshold is 16 MiB per replica, and the read gives 22.9 MiB.
SELECT count() FROM t_auto_threshold GROUP BY key % 10 FORMAT Null
SETTINGS max_threads = 1, automatic_parallel_replicas_min_bytes_per_replica = 'auto', log_comment = '06036_threshold_auto_one_thread_0';
SELECT count() FROM t_auto_threshold GROUP BY key % 10 FORMAT Null
SETTINGS max_threads = 1, automatic_parallel_replicas_min_bytes_per_replica = 'auto', log_comment = '06036_threshold_auto_one_thread_1';

-- Two threads: the threshold is 32 MiB per replica, so the plan with parallel replicas is not even built.
SELECT count() FROM t_auto_threshold GROUP BY key % 11 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = 'auto', log_comment = '06036_threshold_auto_two_threads_0';
SELECT count() FROM t_auto_threshold GROUP BY key % 11 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = 'auto', log_comment = '06036_threshold_auto_two_threads_1';

-- Two threads and an explicit threshold below the read.
SELECT count() FROM t_auto_threshold GROUP BY key % 12 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = '1Mi', log_comment = '06036_threshold_explicit_two_threads_0';
SELECT count() FROM t_auto_threshold GROUP BY key % 12 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = '1Mi', log_comment = '06036_threshold_explicit_two_threads_1';

-- Two threads and no threshold.
SELECT count() FROM t_auto_threshold GROUP BY key % 15 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = 0, log_comment = '06036_threshold_none_two_threads_0';
SELECT count() FROM t_auto_threshold GROUP BY key % 15 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = 0, log_comment = '06036_threshold_none_two_threads_1';

-- Two threads and the thresholds ignored.
SELECT count() FROM t_auto_threshold GROUP BY key % 13 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = 'auto', automatic_parallel_replicas_ignore_thresholds = 1, log_comment = '06036_threshold_ignored_two_threads_0';
SELECT count() FROM t_auto_threshold GROUP BY key % 13 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = 'auto', automatic_parallel_replicas_ignore_thresholds = 1, log_comment = '06036_threshold_ignored_two_threads_1';

-- Two threads and 8 MiB for each: the threshold is 16 MiB per replica again.
SELECT count() FROM t_auto_threshold GROUP BY key % 14 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = 'auto', automatic_parallel_replicas_min_bytes_per_replica_thread = '8Mi', log_comment = '06036_threshold_per_thread_two_threads_0';
SELECT count() FROM t_auto_threshold GROUP BY key % 14 FORMAT Null
SETTINGS max_threads = 2, automatic_parallel_replicas_min_bytes_per_replica = 'auto', automatic_parallel_replicas_min_bytes_per_replica_thread = '8Mi', log_comment = '06036_threshold_per_thread_two_threads_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
    ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected,
    ProfileEvents['AutoParallelReplicasSkippedEarly'] > 0 AS skipped_early,
    ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06036_threshold_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_auto_threshold;
