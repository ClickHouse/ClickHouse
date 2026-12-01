-- Automatic parallel replicas build the plan with parallel replicas with `automatic_parallel_replicas_mode` and
-- `force_primary_key` overridden, and that plan replaces the single-node plan as a whole. `getSetting` must report
-- the values the query set in it, also above the part of the plan the two plans are matched on (`HAVING` here).

DROP TABLE IF EXISTS t_autopr_probe_settings;
CREATE TABLE t_autopr_probe_settings (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 128;
INSERT INTO t_autopr_probe_settings SELECT number FROM numbers(1000000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, max_parallel_replicas = 3, automatic_parallel_replicas_mode = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    automatic_parallel_replicas_min_bytes_per_replica = 1, merge_tree_min_bytes_per_task_for_remote_reading = 1,
    max_threads = 16, max_threads_min_free_memory_per_thread = 0, use_query_condition_cache = 0, serialize_query_plan = 0,
    enable_shared_storage_snapshot_in_query = 1, optimize_use_implicit_projections = 0;

-- The first run collects the statistics, the second decides on them.
SELECT sum(id) FROM t_autopr_probe_settings
HAVING toString(sum(id)) > concat('4', repeat(toString(9 - getSetting('automatic_parallel_replicas_mode')), 9))
SETTINGS log_comment = 'probe_having_1';
SELECT sum(id) FROM t_autopr_probe_settings
HAVING toString(sum(id)) > concat('4', repeat(toString(9 - getSetting('automatic_parallel_replicas_mode')), 9))
SETTINGS log_comment = 'probe_having_2';

-- The replicas compute the filter with the same value as well, with both kinds of parallel replicas.
SELECT count() FROM t_autopr_probe_settings WHERE id < 100000 * (1 + getSetting('automatic_parallel_replicas_mode'))
SETTINGS parallel_replicas_plan_based = 0, log_comment = 'probe_where_query_1';
SELECT count() FROM t_autopr_probe_settings WHERE id < 100000 * (1 + getSetting('automatic_parallel_replicas_mode'))
SETTINGS parallel_replicas_plan_based = 0, log_comment = 'probe_where_query_2';
SELECT count() FROM t_autopr_probe_settings WHERE id < 100000 * (2 + getSetting('automatic_parallel_replicas_mode'))
SETTINGS parallel_replicas_plan_based = 1, log_comment = 'probe_where_plan_1';
SELECT count() FROM t_autopr_probe_settings WHERE id < 100000 * (2 + getSetting('automatic_parallel_replicas_mode'))
SETTINGS parallel_replicas_plan_based = 1, log_comment = 'probe_where_plan_2';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['AutoParallelReplicasApplied'] AS applied
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  -- `probe_` cannot collide with the comment the test harness sets, which starts with the test name
  AND log_comment LIKE 'probe_%'
  -- the replicas run sub-queries under the same comment; keep only the initiating query
  AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_autopr_probe_settings;
