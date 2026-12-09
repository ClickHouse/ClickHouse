-- Tags: no-fasttest, no-distributed-cache, no-parallel-replicas
-- Needs object storage; the executor does not run with the distributed cache; with parallel replicas the counters stay on the replicas.

-- With the experimental `ReaderExecutor`, a thread of `MergeTreeReadPool` that has read its share takes the end of the
-- queue of another thread on a remote disk. 16 threads steal from each other at the end of their shares: every row is
-- read once.

DROP TABLE IF EXISTS t_one;
DROP TABLE IF EXISTS t_parts;
DROP TABLE IF EXISTS t_idx;

CREATE TABLE t_one (k UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_no_cache', index_granularity = 64, index_granularity_bytes = '10Mi',
    min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_one SELECT number, toString(cityHash64(number)) FROM numbers(200000);
OPTIMIZE TABLE t_one FINAL;

CREATE TABLE t_parts AS t_one;
SYSTEM STOP MERGES t_parts;
-- 64 parts of 49 granules.
INSERT INTO t_parts SELECT number, toString(cityHash64(number)) FROM numbers(200000)
SETTINGS max_block_size = 3125, max_insert_block_size = 3125, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, max_insert_threads = 1;

CREATE TABLE t_idx (k UInt64, s String, INDEX i_s s TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_no_cache', index_granularity = 64, index_granularity_bytes = '10Mi',
    min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_idx SELECT number, toString(cityHash64(number)) FROM numbers(200000);
OPTIMIZE TABLE t_idx FINAL;

SET use_reader_executor = 1, remote_filesystem_read_method = 'read', enable_filesystem_cache = 0;
SET max_threads = 16, max_threads_min_free_memory_per_thread = 0, max_streams_to_max_threads_ratio = 1, merge_tree_min_bytes_per_read_stream = 0;
SET merge_tree_min_rows_for_concurrent_read = 64, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 1;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET read_backoff_min_latency_ms = 0;
SET use_uncompressed_cache = 0, use_query_condition_cache = 0;

SELECT 'one part, full scan',
    (count(), sum(k), sum(cityHash64(s))) = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers(200000))
FROM t_one SETTINGS log_comment = '06070_full_scan';

SELECT 'one part, key ranges',
    (count(), sum(k), sum(cityHash64(s))) = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers(200000)
        WHERE number BETWEEN 1000 AND 30000 OR number BETWEEN 50000 AND 90000 OR number BETWEEN 120000 AND 199000)
FROM t_one WHERE k BETWEEN 1000 AND 30000 OR k BETWEEN 50000 AND 90000 OR k BETWEEN 120000 AND 199000;

-- Every key range is one granule, so the end of a queue is whole ranges.
SELECT 'one part, point key ranges',
    (count(), sum(k), sum(cityHash64(s))) = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers(200000)
        WHERE number % 1000 = 0)
FROM t_one WHERE k IN (SELECT number * 1000 FROM numbers(200)) SETTINGS max_streams_to_max_threads_ratio = 2;

-- 32 streams of about 97 granules with tasks of 64: a stream that has not started yet gives one task from its end.
SELECT 'one part, short queues',
    (count(), sum(k), sum(cityHash64(s))) = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers(200000))
FROM t_one SETTINGS max_streams_to_max_threads_ratio = 2, merge_tree_min_read_task_size = 64;

-- With more streams than threads, a stream that has not started yet is stolen from, so whole parts move.
SELECT 'parts, full scan',
    (count(), sum(k), sum(cityHash64(s))) = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers(200000))
FROM t_parts SETTINGS max_streams_to_max_threads_ratio = 2;

SELECT 'parts, key ranges',
    (count(), sum(k), sum(cityHash64(s))) = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers(200000)
        WHERE number BETWEEN 1000 AND 30000 OR number BETWEEN 50000 AND 90000 OR number BETWEEN 120000 AND 199000)
FROM t_parts WHERE k BETWEEN 1000 AND 30000 OR k BETWEEN 50000 AND 90000 OR k BETWEEN 120000 AND 199000
SETTINGS max_streams_to_max_threads_ratio = 2;

-- The share of a thread holds whole stripes of the columns cache (256 granules here) only with at most 12 threads.
SELECT 'one part, columns cache',
    (count(), sum(k), sum(cityHash64(s))) = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers(200000))
FROM t_one SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1, max_threads = 8;

-- The ranges refiner drops the granules that the skip index excludes while the tasks are cut.
SELECT 'ranges refiner',
    (count(), sum(k), sum(cityHash64(s))) = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers(200000)
        WHERE toString(cityHash64(number)) IN (toString(cityHash64(1000)), toString(cityHash64(60000)), toString(cityHash64(150000))))
FROM t_idx WHERE s IN (toString(cityHash64(1000)), toString(cityHash64(60000)), toString(cityHash64(150000)))
SETTINGS use_indexes_refiner_in_read_pools = 1, use_skip_indexes_on_data_read = 1, use_skip_indexes = 1, max_rows_to_read = 0,
    log_comment = '06070_refiner';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['ReaderExecutorBytesFromSource'] > 0 AS executor_ran,
    log_comment != '06070_refiner' OR ProfileEvents['ReadPoolRangeRefinerDroppedMarks'] > 0 AS refiner_ran
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06070_full_scan', '06070_refiner')
ORDER BY log_comment;

DROP TABLE t_one;
DROP TABLE t_parts;
DROP TABLE t_idx;
