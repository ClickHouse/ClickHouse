-- The prefetched read pool cuts the mark ranges of a part into read tasks of one prefetch step.
-- The step is filesystem_prefetch_step_marks, or filesystem_prefetch_step_bytes divided by the
-- average size of a mark when the first one is zero, and it is never below
-- merge_tree_min_read_task_size.
-- Expected behaviour source: the declarations of filesystem_prefetch_step_bytes,
-- filesystem_prefetch_step_marks and filesystem_prefetch_max_memory_usage in src/Core/Settings.cpp
-- ("Prefetch step in bytes/marks. Zero means auto", "Maximum memory usage for prefetches") and of
-- merge_tree_min_read_task_size ("Hard lower limit on the task size").

DROP TABLE IF EXISTS prefetch_task_split;

CREATE TABLE prefetch_task_split (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0;

INSERT INTO prefetch_task_split SELECT number FROM numbers(12);

-- Read through the prefetched pool: two streams over one local part of twelve one-row granules.
SET allow_prefetched_read_pool_for_local_filesystem = 1;
SET local_filesystem_read_method = 'pread_threadpool';
SET max_threads = 2;
SET max_streams_to_max_threads_ratio = 1;
SET merge_tree_min_rows_for_concurrent_read = 0;
SET merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_read_task_size = 4;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET optimize_move_to_prewhere = 0;
SET use_query_condition_cache = 0;
-- Pinned so that the mark ranges are always spread among streams: ordered layers (aggregation or
-- reading in order) and projections each replace the pool that this test is about.
SET optimize_aggregation_in_order = 0;
SET optimize_read_in_order = 0;
SET optimize_use_implicit_projections = 0;
SET optimize_use_projections = 0;
SET filesystem_prefetch_max_memory_usage = '1Gi';
SET filesystem_prefetch_step_marks = 0;
SET filesystem_prefetch_step_bytes = 1;

-- Splitting a read into intersecting and non-intersecting ranges keeps every granule of a level-0
-- part on the intersecting side, because such a part may hold duplicate keys. The non-intersecting
-- side is then read by a prefetched pool that holds no part at all, and it has to produce no task
-- instead of dividing zero marks between the two streams. The twelve distinct keys still arrive,
-- through the merging layers of the intersecting side.
SELECT uniqExact(k) FROM prefetch_task_split
SETTINGS merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 1;

-- Here the primary key leaves two mark ranges, of four and of five marks. A
-- filesystem_prefetch_step_bytes of one byte asks for less than a whole mark and is rounded up to
-- one, and merge_tree_min_read_task_size then raises the step to four marks, so the first task ends
-- exactly at the end of the first range. Granule 7 is read as well, because its key interval [7, 8]
-- may hold the value 8; its single row is dropped by the WHERE condition.
SELECT count(), sum(k) FROM prefetch_task_split WHERE k IN (0, 1, 2, 3, 8, 9, 10, 11);

DROP TABLE prefetch_task_split;
