-- The plan with parallel replicas that automatic parallel replicas build to compare with is not analyzed by indexes, so
-- its read would order the PREWHERE conditions over whole parts, unlike the single-node read: the two plans would not
-- match.

-- Statistics: the single-node read selects too few marks to load statistics and orders the conditions by the sizes of
-- their columns, while over the whole part statistics would be loaded and put `ts` first.

DROP TABLE IF EXISTS t_autopr_prewhere_order;
DROP TABLE IF EXISTS t_autopr_prewhere_order_sizes;

SET materialize_statistics_on_insert = 1;

-- Wide parts and fixed codecs keep the sizes of the columns, which decide the order: `g` is somewhat smaller than `ts`.
CREATE TABLE t_autopr_prewhere_order (k UInt8, ts DateTime CODEC(LZ4), g UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY (k, ts)
SETTINGS index_granularity = 1024, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    ratio_of_defaults_for_sparse_serialization = 1, auto_statistics_types = 'basic, uniq_v2';

INSERT INTO t_autopr_prewhere_order
SELECT number % 4, toDateTime('2026-01-01 00:00:00') + number, cityHash64(number) % 4096 FROM numbers(1000000);

-- Column sizes: the single-node read selects the partition where `b` is the smaller column, while over the whole table
-- `a` is.
CREATE TABLE t_autopr_prewhere_order_sizes (p UInt8, a UInt64 CODEC(LZ4), b UInt64 CODEC(LZ4))
ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
SETTINGS index_granularity = 1024, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    ratio_of_defaults_for_sparse_serialization = 1, auto_statistics_types = '';

INSERT INTO t_autopr_prewhere_order_sizes SELECT 0, cityHash64(number), number % 3 FROM numbers(200000);
INSERT INTO t_autopr_prewhere_order_sizes SELECT 1, number % 3, cityHash64(number) FROM numbers(2000000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0, serialize_query_plan = 0;
SET optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1, move_primary_key_columns_to_end_of_prewhere = 1,
    use_statistics = 1, min_marks_per_part_to_load_statistics = 100, use_query_condition_cache = 0;

SELECT count() FROM t_autopr_prewhere_order WHERE g < 1365 AND ts >= toDateTime('2026-01-12 13:30:00')
FORMAT Null SETTINGS log_comment = '06137_statistics';

SELECT count() FROM t_autopr_prewhere_order_sizes WHERE p = 0 AND a % 7 = 1 AND b % 5 = 2
FORMAT Null SETTINGS use_statistics = 0, log_comment = '06137_sizes';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
       ProfileEvents['AutoParallelReplicasPlansNotComparable'] AS not_comparable,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS no_statistics
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('06137_statistics', '06137_sizes') AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_autopr_prewhere_order;
DROP TABLE t_autopr_prewhere_order_sizes;
