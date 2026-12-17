-- Tags: zookeeper, no-object-storage, no-shared-merge-tree
-- no-object-storage, no-shared-merge-tree: the parts must go to a local disk, where final part flushes are not delayed by
-- default (`max_insert_delayed_streams_for_parallel_write` is 0 there); object storage delays them on purpose.

-- An INSERT of several blocks into a MergeTree table kept the previous block's part (its whole block and its write
-- buffers) in memory until the next block was written, even when final part flushes are not delayed.
-- The same INSERT runs with the default and with a forced delay: the default must need clearly less memory, and
-- write the same parts.
-- The table settings fix the size of the part's write buffers: in this query the block itself can stay referenced a
-- little longer by the chunk the sink passes on, so the buffers are what the memory check relies on.

SET max_insert_threads = 1, max_threads = 1, max_block_size = 10000, min_insert_block_size_rows = 100000,
    min_insert_block_size_bytes = 0, max_insert_block_size = 100000, insert_keeper_fault_injection_probability = 0,
    insert_deduplicate = 0;

DROP TABLE IF EXISTS t_finish_part;
DROP TABLE IF EXISTS t_finish_part_replicated SYNC;

CREATE TABLE t_finish_part (c0 String, c1 String, c2 String, c3 String, c4 String, c5 String, c6 String, c7 String, c8 String, c9 String)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_columns_to_activate_adaptive_write_buffer = 1000, max_compress_block_size = 1048576,
    min_compress_block_size = 65536;
CREATE TABLE t_finish_part_replicated AS t_finish_part
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_finish_part_replicated', 'r1') ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_columns_to_activate_adaptive_write_buffer = 1000, max_compress_block_size = 1048576,
    min_compress_block_size = 65536;

SYSTEM STOP MERGES t_finish_part;
SYSTEM STOP MERGES t_finish_part_replicated;

-- 4 blocks of 100,000 rows; the same rows in every INSERT (fixed seed).
INSERT INTO t_finish_part SELECT * FROM generateRandom(
    'c0 String, c1 String, c2 String, c3 String, c4 String, c5 String, c6 String, c7 String, c8 String, c9 String', 1, 8, 1)
LIMIT 400000 SETTINGS log_comment = '06297_default';
INSERT INTO t_finish_part SELECT * FROM generateRandom(
    'c0 String, c1 String, c2 String, c3 String, c4 String, c5 String, c6 String, c7 String, c8 String, c9 String', 1, 8, 1)
LIMIT 400000 SETTINGS log_comment = '06297_delayed', max_insert_delayed_streams_for_parallel_write = 1000000;
INSERT INTO t_finish_part_replicated SELECT * FROM generateRandom(
    'c0 String, c1 String, c2 String, c3 String, c4 String, c5 String, c6 String, c7 String, c8 String, c9 String', 1, 8, 1)
LIMIT 400000 SETTINGS log_comment = '06297_replicated_default';
INSERT INTO t_finish_part_replicated SELECT * FROM generateRandom(
    'c0 String, c1 String, c2 String, c3 String, c4 String, c5 String, c6 String, c7 String, c8 String, c9 String', 1, 8, 1)
LIMIT 400000 SETTINGS log_comment = '06297_replicated_delayed', max_insert_delayed_streams_for_parallel_write = 1000000;

-- Each INSERT wrote 4 parts, and the 4 parts of the first one are the same as those of the second one.
SELECT table, parts, total_rows, arraySlice(hashes, 1, 4) = arraySlice(hashes, 5, 4)
FROM
(
    SELECT table, count() AS parts, sum(rows) AS total_rows,
        arrayMap(x -> x.2, arraySort(groupArray((min_block_number, hash_of_all_files)))) AS hashes
    FROM system.parts
    WHERE database = currentDatabase() AND table LIKE 't_finish_part%' AND active
    GROUP BY table
)
ORDER BY table;

SYSTEM FLUSH LOGS query_log;

SELECT
    sumIf(memory_usage, log_comment = '06297_default') < 0.8 * sumIf(memory_usage, log_comment = '06297_delayed'),
    sumIf(memory_usage, log_comment = '06297_replicated_default') < 0.8 * sumIf(memory_usage, log_comment = '06297_replicated_delayed')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06297_%';

DROP TABLE t_finish_part;
DROP TABLE t_finish_part_replicated SYNC;
