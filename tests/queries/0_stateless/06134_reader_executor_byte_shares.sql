-- Tags: no-fasttest, no-parallel-replicas
-- no-fasttest: needs the MinIO disk; no-parallel-replicas: the shares are cut by another pool there.

-- With the ReaderExecutor, a read of one `String` column from at most 4 parts on a remote disk cuts the shares
-- of its threads by the bytes the readers request, not by marks. With const size tasks off, a thread reads its
-- share of a part as one task, and with `max_block_size` above the rows of a share each task is one block, so
-- `blockSize` shows the shares. `s` has 10 bytes per row in the first half of `t_one` and 1000 in the second.
-- The table settings fix the compressed blocks, whose bounds the shares follow.

SET use_reader_executor = 1, remote_filesystem_read_method = 'read', force_read_through_distributed_cache = 0;
SET max_threads = 2, max_streams_to_max_threads_ratio = 1, max_threads_min_free_memory_per_thread = 0;
SET max_block_size = 65536, preferred_block_size_bytes = 0, preferred_max_column_in_block_size_bytes = 0;
SET merge_tree_use_const_size_tasks_for_remote_reading = 0, merge_tree_min_rows_for_concurrent_read = 64,
    merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 1,
    merge_tree_min_bytes_per_task_for_remote_reading = 1;
SET read_backoff_min_latency_ms = 0, use_columns_cache = 0, max_insert_threads = 1, force_primary_key_reverse_order = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS t_one;
DROP TABLE IF EXISTS t_idx;
DROP TABLE IF EXISTS t_two;
DROP TABLE IF EXISTS t_five;
DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_upd;

CREATE TABLE t_one (k UInt64, s String CODEC(NONE), t String CODEC(NONE)) ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_no_cache', index_granularity = 64, index_granularity_bytes = '10Mi',
    min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, string_serialization_version = 'with_size_stream',
    serialization_info_version = 'with_types', ratio_of_defaults_for_sparse_serialization = 1,
    min_compress_block_size = 65536, max_compress_block_size = 1048576, min_columns_to_activate_adaptive_write_buffer = 0;
CREATE TABLE t_idx AS t_one;
ALTER TABLE t_idx ADD INDEX i_s s TYPE minmax GRANULARITY 1;
CREATE TABLE t_two AS t_one;
CREATE TABLE t_five AS t_one;
CREATE TABLE t_compact AS t_one;
ALTER TABLE t_compact MODIFY SETTING min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
CREATE TABLE t_upd AS t_one SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

SYSTEM STOP MERGES t_one;
SYSTEM STOP MERGES t_idx;
SYSTEM STOP MERGES t_two;
SYSTEM STOP MERGES t_five;
SYSTEM STOP MERGES t_compact;
SYSTEM STOP MERGES t_upd;

INSERT INTO t_one SELECT number, repeat('x', if(number < 2048, 10, 1000)), 'abc' FROM numbers(4096);
INSERT INTO t_idx SELECT number, repeat('x', if(number < 2048, 10, 1000)), 'abc' FROM numbers(4096);
INSERT INTO t_compact SELECT number, repeat('x', if(number < 2048, 10, 1000)), 'abc' FROM numbers(4096);
INSERT INTO t_upd SELECT number, repeat('x', if(number < 2048, 10, 1000)), 'abc' FROM numbers(4096);
UPDATE t_upd SET s = 'y' WHERE k = 5;
INSERT INTO t_two SELECT number, repeat('x', 10), 'abc' FROM numbers(2048);
INSERT INTO t_two SELECT number + 2048, repeat('x', 1000), 'abc' FROM numbers(2048);
INSERT INTO t_five SELECT number, repeat('x', 10), 'abc' FROM numbers(2048);
INSERT INTO t_five SELECT number + 2048, repeat('x', 1000), 'abc' FROM numbers(512);
INSERT INTO t_five SELECT number + 2560, repeat('x', 1000), 'abc' FROM numbers(512);
INSERT INTO t_five SELECT number + 3072, repeat('x', 1000), 'abc' FROM numbers(512);
INSERT INTO t_five SELECT number + 3584, repeat('x', 1000), 'abc' FROM numbers(512);

SELECT table, count(), groupUniqArray(part_type), groupUniqArray(disk_name) FROM system.parts
WHERE database = currentDatabase() AND active AND NOT startsWith(name, 'patch') GROUP BY table ORDER BY table;

SELECT 'one part, 2 threads: by bytes';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_one) WHERE r = 0 GROUP BY b ORDER BY b;
SELECT 'one part, 4 threads: by bytes';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_one) WHERE r = 0 GROUP BY b ORDER BY b
SETTINGS max_threads = 4;
SELECT 'a PREWHERE that reads the column: by bytes';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_one PREWHERE s != 'zzz') WHERE r = 0 GROUP BY b ORDER BY b;
SELECT 'two parts: by bytes';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_two) WHERE r = 0 GROUP BY b ORDER BY b;

SELECT 'a skip index read with the data: by marks';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_idx WHERE s >= 'x') WHERE r = 0 GROUP BY b ORDER BY b
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_indexes_refiner_in_read_pools = 0, max_rows_to_read = 0;
SELECT 'two stages: by marks';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_one PREWHERE k % 2 = 0) WHERE r = 0 GROUP BY b ORDER BY b;
SELECT 'a row policy and a PREWHERE that read the column: two stages, by marks';
CREATE ROW POLICY p_one ON t_one USING s != 'zzz' TO ALL;
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_one PREWHERE s != 'yyy') WHERE r = 0 GROUP BY b ORDER BY b;
DROP ROW POLICY p_one ON t_one;
SELECT 'two columns: by marks';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s, t) AS h FROM t_one) WHERE r = 0 GROUP BY b ORDER BY b;
SELECT 'a patch part: by marks';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_upd) WHERE r = 0 GROUP BY b ORDER BY b;
SELECT 'more than 4 parts: by marks';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_five) WHERE r = 0 GROUP BY b ORDER BY b;
SELECT 'a compact part: by marks';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_compact) WHERE r = 0 GROUP BY b ORDER BY b;
SELECT 'without the ReaderExecutor: by marks';
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_one) WHERE r = 0 GROUP BY b ORDER BY b
SETTINGS use_reader_executor = 0;
SELECT b, count(), max(h) > 0 FROM (SELECT blockSize() AS b, rowNumberInBlock() AS r, cityHash64(s) AS h FROM t_one) WHERE r = 0 GROUP BY b ORDER BY b
SETTINGS remote_filesystem_read_method = 'threadpool', allow_prefetched_read_pool_for_remote_filesystem = 0;

SELECT 'results';
SELECT (count(), sum(k), sum(cityHash64(s))) = (SELECT count(), sum(number), sum(cityHash64(repeat('x', if(number < 2048, 10, 1000)))) FROM numbers(4096))
FROM t_one;
SELECT (count(), sum(k), sum(cityHash64(s))) = (SELECT count(), sum(k), sum(cityHash64(s)) FROM t_one) FROM t_two;
SELECT (count(), sum(k), sum(cityHash64(s))) = (SELECT count(), sum(k), sum(cityHash64(s)) FROM t_one) FROM t_five;
SELECT count(), sum(cityHash64(s)) = (SELECT sum(cityHash64(if(k = 5, 'y', s))) FROM t_one) FROM t_upd;

DROP TABLE t_one;
DROP TABLE t_idx;
DROP TABLE t_two;
DROP TABLE t_five;
DROP TABLE t_compact;
DROP TABLE t_upd;
