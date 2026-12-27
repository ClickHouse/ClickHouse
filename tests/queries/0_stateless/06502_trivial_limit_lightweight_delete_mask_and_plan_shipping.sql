-- Tags: no-fasttest
-- The trivial LIMIT block size reduction is applied in `ReadFromMergeTree::initializePipeline`, which skips it when the
-- parts have lightweight deletes (#70212). Two cases where the reduction must still apply.

DROP TABLE IF EXISTS t_trivial_limit_mask_disabled;
DROP TABLE IF EXISTS t_trivial_limit_shipped;

-- 1. With `apply_deleted_mask = 0` the deleted rows are returned, so every row counts towards the LIMIT.
CREATE TABLE t_trivial_limit_mask_disabled (x UInt64)
ENGINE = MergeTree ORDER BY x
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_trivial_limit_mask_disabled SELECT number FROM numbers(1000);
DELETE FROM t_trivial_limit_mask_disabled WHERE x % 2 = 0 SETTINGS lightweight_deletes_sync = 2;

SELECT x FROM t_trivial_limit_mask_disabled LIMIT 1 SETTINGS apply_deleted_mask = 0, max_rows_to_read = 10, max_threads = 1;

DROP TABLE t_trivial_limit_mask_disabled;

-- 2. A read shipped to the replicas by plan-based parallel replicas keeps the trivial LIMIT, so the replicas read
-- one row of 64 KiB instead of a whole granule of 16 MiB.
CREATE TABLE t_trivial_limit_shipped (id UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = '100Mi';
INSERT INTO t_trivial_limit_shipped SELECT number, repeat('x', 65536) FROM numbers(256)
SETTINGS max_block_size = 256, max_insert_block_size = 256, min_insert_block_size_rows = 256, min_insert_block_size_bytes = 0;

SELECT s = repeat('x', 65536) FROM t_trivial_limit_shipped LIMIT 1
SETTINGS max_threads = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    parallel_replicas_local_plan = 0, parallel_replicas_plan_based = 1,
    max_memory_usage = '8Mi', preferred_block_size_bytes = 0, preferred_max_column_in_block_size_bytes = 0;

DROP TABLE t_trivial_limit_shipped;
