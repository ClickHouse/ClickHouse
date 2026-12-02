-- Tags: no-fasttest, no-random-settings, no-random-merge-tree-settings, no-parallel-replicas, no-distributed-cache
-- no-fasttest: needs an S3 disk.
-- no-parallel-replicas: the sliced pool is used for local reading only.
-- no-distributed-cache: reads through the distributed cache do not make these S3 requests.

-- Every slice of the sliced pool sets a new range for the column readers, which is a request per column
-- on object storage. A part on a remote disk is therefore read in slices of about
-- `merge_tree_min_bytes_per_task_for_remote_reading`, within the budget of
-- `read_in_order_max_bytes_to_prefetch`, not in the small slices of a part on a local disk.

SET optimize_read_in_order = 1;
SET read_in_order_use_virtual_row = 1;
SET read_in_order_use_sliced_pool = 1;
SET max_threads = 4;
SET use_query_condition_cache = 0;
SET merge_tree_min_bytes_per_task_for_remote_reading = '2Mi';
SET read_in_order_max_bytes_to_prefetch = '128Mi';

DROP TABLE IF EXISTS t_sliced_remote;

-- One wide part with 782 marks. A compressed block holds one mark, so that a request never covers
-- the marks of the next slice.
CREATE TABLE t_sliced_remote (k UInt64, v UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_no_cache', index_granularity = 256, index_granularity_bytes = '10Mi',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    min_compress_block_size = 2048, max_compress_block_size = 2048;

INSERT INTO t_sliced_remote SELECT number, cityHash64(number) FROM numbers(200000);

SELECT 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_sliced_remote' AND active;

SELECT 'router in pipeline', countIf(explain LIKE '%MergeTreeInOrderSliceRouter%') > 0
FROM (EXPLAIN PIPELINE SELECT k, v FROM t_sliced_remote ORDER BY k);

-- The same result with large slices, with small slices, and with one reading thread per part.
SELECT 'large slices', cityHash64(groupArray(k)), sum(v) FROM (SELECT k, v FROM t_sliced_remote ORDER BY k);
SELECT 'small slices', cityHash64(groupArray(k)), sum(v) FROM (SELECT k, v FROM t_sliced_remote ORDER BY k)
SETTINGS read_in_order_max_bytes_to_prefetch = 0;
SELECT 'no sliced pool', cityHash64(groupArray(k)), sum(v) FROM (SELECT k, v FROM t_sliced_remote ORDER BY k)
SETTINGS read_in_order_use_sliced_pool = 0;

-- The marks are loaded by the queries above, so the requests below are for column data only.
SELECT k, v FROM t_sliced_remote ORDER BY k FORMAT Null SETTINGS log_comment = '05998_large_slices';
SELECT k, v FROM t_sliced_remote ORDER BY k FORMAT Null SETTINGS log_comment = '05998_small_slices', read_in_order_max_bytes_to_prefetch = 0;

SYSTEM FLUSH LOGS query_log;

-- Large slices grow to 97 marks (an eighth of the part for four threads): about 14 slices of two columns.
-- Small slices stop at 8 marks (`merge_tree_min_read_task_size`): about 100 slices.
SELECT 'requests', large > 0 AND large <= 60 AS large_slices_need_few_requests, small >= 4 * large AS small_slices_need_more_requests
FROM
(
    SELECT
        maxIf(ProfileEvents['S3GetObject'], log_comment = '05998_large_slices') AS large,
        maxIf(ProfileEvents['S3GetObject'], log_comment = '05998_small_slices') AS small
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05998_large_slices', '05998_small_slices')
);

DROP TABLE t_sliced_remote;
