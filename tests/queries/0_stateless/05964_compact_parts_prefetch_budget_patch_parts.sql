-- Tags: no-random-settings, no-random-merge-tree-settings

-- The prefetched read pool must account the buffers of the readers of patch parts in `filesystem_prefetch_max_memory_usage`:
-- they are prefetched together with the readers of the part.

DROP TABLE IF EXISTS t_prefetch_patch;
DROP TABLE IF EXISTS t_prefetch_no_patch;

CREATE TABLE t_prefetch_patch (id UInt64, s String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 512, min_bytes_for_wide_part = '10G', storage_policy = 'default',
    enable_block_number_column = 1, enable_block_offset_column = 1, compact_parts_max_granules_to_buffer = 128;
CREATE TABLE t_prefetch_no_patch AS t_prefetch_patch;

INSERT INTO t_prefetch_patch SELECT number, '' FROM numbers(65536);
INSERT INTO t_prefetch_no_patch SELECT number, '' FROM numbers(65536);

SET allow_experimental_lightweight_update = 1;
UPDATE t_prefetch_patch SET s = randomString(1024) WHERE id % 16 = 0;

SET allow_prefetched_read_pool_for_local_filesystem = 1, local_filesystem_read_method = 'pread_threadpool',
    local_filesystem_read_prefetch = 1, use_reader_executor = 0, filesystem_prefetches_limit = 0,
    max_threads = 2, enable_parallel_replicas = 0, max_read_buffer_size_local_fs = 262144, filesystem_prefetch_step_marks = 1,
    merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1, apply_patch_parts = 1;

-- Every column read from a Compact part is charged by the size of its data file, capped by `max_read_buffer_size_local_fs`
-- (262144 bytes). A patched read of the part reads 5 columns (`s.size0` and the 4 columns to match the rows of the patch part),
-- and the patch part is read with the same 5 columns: 5 * 262144 = 1310720 bytes without the patch part, 2621440 bytes with it.
-- The budget fits the buffers of the part, but not together with the buffers of the patch part.
SELECT sum(length(s)) FROM t_prefetch_no_patch SETTINGS filesystem_prefetch_max_memory_usage = 2000000, log_comment = '05964_no_patch';
SELECT sum(length(s)) FROM t_prefetch_patch SETTINGS filesystem_prefetch_max_memory_usage = 2000000, log_comment = '05964_patch_small_budget';
SELECT sum(length(s)) FROM t_prefetch_patch SETTINGS filesystem_prefetch_max_memory_usage = '1Gi', log_comment = '05964_patch_large_budget';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, asynchronous_read_counters['total_prefetch_tasks'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment LIKE '05964\\_%' AND query_kind = 'Select'
ORDER BY log_comment;

DROP TABLE t_prefetch_patch;
DROP TABLE t_prefetch_no_patch;
