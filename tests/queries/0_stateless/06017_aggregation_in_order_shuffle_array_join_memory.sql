-- `ARRAY JOIN` with lazily replicated columns produces input chunks that are much larger than `max_block_size`
-- once materialized: each wide key is repeated once per array element. The per-shard merges of
-- `aggregation_in_order_shuffle` materialize the replicated sort columns of every piece they consume, so
-- `BufferedShardByHashTransform` splits such chunks into slices of at most `max_block_size` rows. Without that,
-- the shuffle needed about 1 GB here, while the ordinary aggregation in order fits into 100 MB.

SET enable_parallel_replicas = 0, max_rows_to_group_by = 0, read_in_order_use_virtual_row = 0;
SET merge_tree_min_rows_for_concurrent_read = 0, merge_tree_min_bytes_for_concurrent_read = 0;
SET optimize_aggregation_in_order = 1, max_threads = 4, max_block_size = 64, enable_lazy_columns_replication = 1;

DROP TABLE IF EXISTS t_aio_shuffle_array_join;

CREATE TABLE t_aio_shuffle_array_join (k String, a Array(UInt64)) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 64;

SYSTEM STOP MERGES t_aio_shuffle_array_join;
INSERT INTO t_aio_shuffle_array_join SELECT concat(toString(number % 4), repeat('x', 4096)), range(4096) FROM numbers(16);
INSERT INTO t_aio_shuffle_array_join SELECT concat(toString(number % 4), repeat('x', 4096)), range(4096) FROM numbers(16);

-- The query really goes through the repartitioning stage.
SELECT countIf(explain LIKE '%BufferedShardByHashTransform%') > 0
FROM (EXPLAIN PIPELINE SELECT k, count() FROM t_aio_shuffle_array_join ARRAY JOIN a AS e GROUP BY k SETTINGS aggregation_in_order_shuffle = 1);

-- Four groups of 32768 rows.
SELECT substring(k, 1, 1) AS key, count()
FROM t_aio_shuffle_array_join ARRAY JOIN a AS e
GROUP BY k ORDER BY key
SETTINGS aggregation_in_order_shuffle = 1, max_memory_usage = '100M';

DROP TABLE t_aio_shuffle_array_join;
