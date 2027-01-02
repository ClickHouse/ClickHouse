-- Tags: no-random-settings, no-random-merge-tree-settings
-- The replicas of plan-based parallel replicas build their `SortingStep` from the serialized plan. It must keep
-- `read_in_order_use_buffering`, so the replicas buffer the streams of a read in order in front of their merge.

DROP TABLE IF EXISTS t_read_in_order_buffering;
CREATE TABLE t_read_in_order_buffering (k UInt32, ts UInt32, v UInt64) ENGINE = MergeTree ORDER BY (k, ts) SETTINGS index_granularity = 128;
INSERT INTO t_read_in_order_buffering SELECT number % 100, intHash32(number), intHash64(number) FROM numbers(1000000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1, parallel_replicas_plan_based = 1,
    max_threads = 4, log_processors_profiles = 1, use_query_condition_cache = 0;

SELECT ts, v FROM t_read_in_order_buffering WHERE v % 100 = 1 ORDER BY k, ts LIMIT 1000
SETTINGS read_in_order_use_buffering = 1, log_comment = '06323_buffering' FORMAT Null;
SELECT ts, v FROM t_read_in_order_buffering WHERE v % 100 = 1 ORDER BY k, ts LIMIT 1000
SETTINGS read_in_order_use_buffering = 0, log_comment = '06323_no_buffering' FORMAT Null;

SYSTEM FLUSH LOGS query_log, processors_profile_log;

-- For each query: whether the other replicas ran, and whether their pipelines have `BufferChunks`.
SELECT
    q.log_comment,
    countIf(p.query_id != p.initial_query_id) > 0 AS replicas_ran,
    countIf(p.query_id != p.initial_query_id AND p.name = 'BufferChunks') > 0 AS replicas_buffer
FROM system.query_log AS q
INNER JOIN system.processors_profile_log AS p ON p.initial_query_id = q.query_id
WHERE q.current_database = currentDatabase() AND q.event_date >= yesterday() AND p.event_date >= yesterday()
    AND p.event_time >= now() - 600
    AND q.type = 'QueryFinish' AND q.is_initial_query AND q.log_comment IN ('06323_buffering', '06323_no_buffering')
GROUP BY q.log_comment
ORDER BY q.log_comment
SETTINGS max_rows_to_read = 0; -- system.processors_profile_log can be really big

DROP TABLE t_read_in_order_buffering;
