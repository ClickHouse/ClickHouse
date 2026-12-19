-- One entry of the patch join cache is shared by all read tasks of a base part: `getRangesInPatchPartJoin`
-- returns the whole chunk of the patch part for every task, so every task after the first one finds the
-- ranges of that chunk already registered in the entry and only waits for them.
-- Expected behaviour, docs/reference/statements/update.mdx: UPDATE assigns the new value to the rows for
-- which the filter expression is non-zero and the updated values are immediately visible in SELECT, so the
-- result must be the same for any number of read tasks, buckets, threads and block size.

SET insert_keeper_fault_injection_probability = 0.0;
SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_patch_join_shared SYNC;

CREATE TABLE t_patch_join_shared (id UInt64, v UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    patch_parts_version = 'v1',
    apply_patches_on_merge = 0,
    index_granularity = 4,
    index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0;

-- The two parts must still exist when the patch is written, so that the patch has two source parts.
SYSTEM STOP MERGES t_patch_join_shared;

INSERT INTO t_patch_join_shared SELECT number, 0 FROM numbers(40);
INSERT INTO t_patch_join_shared SELECT number + 40, 0 FROM numbers(40);

-- One patch part for the rows of both inserted parts.
UPDATE t_patch_join_shared SET v = 10 WHERE id IN (0, 79);

SYSTEM START MERGES t_patch_join_shared;

-- The merged part covers both source parts of the patch, so the patch is applied in the `Join` mode.
OPTIMIZE TABLE t_patch_join_shared PARTITION ID 'all' FINAL;

-- Many small read tasks over the single merged part, all of them served by one cache entry.
SELECT count(), sum(v) FROM t_patch_join_shared
SETTINGS apply_patch_parts = 1, apply_patch_parts_join_cache_buckets = 1, max_threads = 1,
    max_block_size = 4, merge_tree_min_read_task_size = 2,
    merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;

-- The same with several buckets and several threads.
SELECT count(), sum(v) FROM t_patch_join_shared
SETTINGS apply_patch_parts = 1, apply_patch_parts_join_cache_buckets = 8, max_threads = 4,
    max_block_size = 4, merge_tree_min_read_task_size = 2,
    merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;

-- One read task for the whole part.
SELECT count(), sum(v) FROM t_patch_join_shared
SETTINGS apply_patch_parts = 1, apply_patch_parts_join_cache_buckets = 1, max_threads = 1,
    max_block_size = 65409, merge_tree_min_read_task_size = 1024;

-- The updated rows are read with the same value by small read tasks.
SELECT id, v FROM t_patch_join_shared WHERE v > 0 ORDER BY id
SETTINGS apply_patch_parts = 1, apply_patch_parts_join_cache_buckets = 1, max_threads = 1,
    max_block_size = 4, merge_tree_min_read_task_size = 2,
    merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;

DROP TABLE t_patch_join_shared SYNC;
