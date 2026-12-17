-- A join sharded by `query_plan_join_shard_by_partitions` whose shards build their hash tables on
-- several threads squashes the right side of every shard before it is added to the hash table, to
-- blocks of at least `min_joined_block_size_rows` rows or `min_joined_block_size_bytes` bytes
-- (`QueryPipelineBuilder::joinPipelinesByShards`). With `min_joined_block_size_rows` = 0 the minimum
-- in bytes decides alone: a `SimpleSquashingTransform` is put under every `FillingRightJoinSide` of a
-- shard when it is above 0 and nothing is squashed when both minimums are 0. The squashing only
-- re-chunks the right side, so the rows of the join must be the same either way.
-- Expected behaviour: the descriptions of `min_joined_block_size_rows`, `min_joined_block_size_bytes`
-- and `query_plan_join_shard_by_partitions` in `src/Core/Settings.cpp`.

SET enable_analyzer = 1;
SET max_threads = 8;
-- Keep all eight read streams when the server is low on free memory: the default of 1 GiB per thread
-- lowers `max_threads` below the two shards of four streams that this test needs; 0 disables the limit
-- (the description of `max_threads_min_free_memory_per_thread` in `src/Core/Settings.cpp`).
SET max_threads_min_free_memory_per_thread = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- The other sharding pass takes the joins it can shard first.
SET query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_join_shard_by_partitions = 1;
-- Only a join which builds its hash table on several threads squashes the right side of a shard.
SET join_algorithm = 'parallel_hash', hash_join_layout = 'parallel';
-- Randomized settings which decide the shape of the sharded pipeline.
SET query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0;
SET optimize_read_in_order = 0, query_plan_read_in_order_through_join = 0;
SET enable_join_runtime_filters = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET query_plan_remove_unused_joins = 0, query_plan_convert_outer_join_to_inner_join = 0;
-- Both tables are read by all the streams, so that a shard has more than one of them.
SET merge_tree_min_rows_for_concurrent_read = 1;
-- An unmatched left row of the `LEFT JOIN` keeps the default of the right column, not NULL.
SET join_use_nulls = 0;

DROP TABLE IF EXISTS jsq_l;
DROP TABLE IF EXISTS jsq_r;

CREATE TABLE jsq_l (k UInt64, v UInt64) ENGINE = MergeTree PARTITION BY k % 2 ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
CREATE TABLE jsq_r (k UInt64, w String) ENGINE = MergeTree PARTITION BY k % 2 ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';

-- Two partitions of the same size in both tables and eight streams: two shards of four streams each.
INSERT INTO jsq_l SELECT number, number * 3 FROM numbers(6000);
INSERT INTO jsq_r SELECT number, hex(number) FROM numbers(5800);

SELECT 'a shard of four build streams';
-- `Streams of shards` is the number of streams of each shard; `cloneForShard` makes a join which is
-- built in parallel for a shard of more than one stream.
SELECT extract(explain, 'Streams of shards: .*')
FROM (EXPLAIN actions = 1 SELECT l.k, l.v, r.w FROM jsq_l AS l INNER JOIN jsq_r AS r ON l.k = r.k)
WHERE explain LIKE '%Streams of shards%';

SELECT 'squashing under the FillingRightJoinSide of a shard';
-- A child is printed under its parent, so the right side of a shard is squashed exactly when a
-- `SimpleSquashingTransform` follows a `FillingRightJoinSide`.
WITH (SELECT groupArray(explain) FROM (
        EXPLAIN PIPELINE SELECT l.k, l.v, r.w FROM jsq_l AS l INNER JOIN jsq_r AS r ON l.k = r.k
        SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0)) AS p
SELECT arrayExists((a, b) -> a LIKE '%FillingRightJoinSide%' AND b LIKE '%SimpleSquashingTransform%',
    arrayPopBack(p), arrayPopFront(p));
WITH (SELECT groupArray(explain) FROM (
        EXPLAIN PIPELINE SELECT l.k, l.v, r.w FROM jsq_l AS l INNER JOIN jsq_r AS r ON l.k = r.k
        SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 1048576)) AS p
SELECT arrayExists((a, b) -> a LIKE '%FillingRightJoinSide%' AND b LIKE '%SimpleSquashingTransform%',
    arrayPopBack(p), arrayPopFront(p));
WITH (SELECT groupArray(explain) FROM (
        EXPLAIN PIPELINE SELECT l.k, l.v, r.w FROM jsq_l AS l INNER JOIN jsq_r AS r ON l.k = r.k
        SETTINGS min_joined_block_size_rows = 4096, min_joined_block_size_bytes = 0)) AS p
SELECT arrayExists((a, b) -> a LIKE '%FillingRightJoinSide%' AND b LIKE '%SimpleSquashingTransform%',
    arrayPopBack(p), arrayPopFront(p));

SELECT 'the rows of the join do not depend on the squashing';
-- 5800 matched rows for the `INNER JOIN`, and 200 unmatched left rows more for the `LEFT JOIN`.
SELECT count(), sum(l.v), sum(cityHash64(r.w)) FROM jsq_l AS l INNER JOIN jsq_r AS r ON l.k = r.k
SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SELECT count(), sum(l.v), sum(cityHash64(r.w)) FROM jsq_l AS l INNER JOIN jsq_r AS r ON l.k = r.k
SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 1048576;
SELECT count(), sum(l.v), sum(cityHash64(r.w)) FROM jsq_l AS l LEFT JOIN jsq_r AS r ON l.k = r.k
SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SELECT count(), sum(l.v), sum(cityHash64(r.w)) FROM jsq_l AS l LEFT JOIN jsq_r AS r ON l.k = r.k
SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 1048576;

DROP TABLE jsq_l;
DROP TABLE jsq_r;
