-- Tags: no-random-settings, no-random-merge-tree-settings
-- With plan-based parallel replicas, the initiator buffers the sorted streams of the replicas in front of its merge, as with
-- query-based parallel replicas: a replica sends its requests for read tasks over the same connection as its rows.

DROP TABLE IF EXISTS t_merge_buffering;
CREATE TABLE t_merge_buffering (k UInt32, ts UInt32, v UInt64) ENGINE = MergeTree ORDER BY (k, ts) SETTINGS index_granularity = 128;
INSERT INTO t_merge_buffering SELECT number % 100, intHash32(number), intHash64(number) FROM numbers(100000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1, parallel_replicas_plan_based = 1,
    parallel_replicas_min_number_of_rows_per_replica = 0, max_threads = 4;

-- The processor below the merge of the streams of the three replicas.
SELECT lines[indexOf(lines, 'MergingSortedTransform 3 → 1') + 1] FROM (
    SELECT groupArray(trimLeft(explain)) AS lines
    FROM (EXPLAIN PIPELINE SELECT k, ts FROM t_merge_buffering ORDER BY k, ts SETTINGS read_in_order_use_buffering = 1)
    WHERE NOT startsWith(trimLeft(explain), '('));

SELECT lines[indexOf(lines, 'MergingSortedTransform 3 → 1') + 1] FROM (
    SELECT groupArray(trimLeft(explain)) AS lines
    FROM (EXPLAIN PIPELINE SELECT k, ts FROM t_merge_buffering ORDER BY k, ts SETTINGS read_in_order_use_buffering = 0)
    WHERE NOT startsWith(trimLeft(explain), '('));

-- All rows, in order.
SELECT count(), groupArray((k, ts)) = arraySort(groupArray((k, ts))) FROM (SELECT k, ts FROM t_merge_buffering ORDER BY k, ts);

DROP TABLE t_merge_buffering;
