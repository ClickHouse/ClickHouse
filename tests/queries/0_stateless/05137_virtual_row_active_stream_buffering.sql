-- Disable force_primary_key_reverse_order: the test checks the number of rows read by `ORDER BY` in the sorting key direction
SET force_primary_key_reverse_order = 0;
SET max_threads = 4, max_block_size = 128, max_parallel_replicas = 1;
SET read_in_order_use_sliced_pool = 0; -- this test pins the reading thread per part; the setting is randomized by the test runner
SET optimize_read_in_order = 1, read_in_order_use_virtual_row = 1;
SET read_in_order_use_buffering = 1, read_in_order_virtual_row_prefetch_window = 0;
SET read_in_order_two_level_merge_threshold = 1000000;
SET optimize_move_to_prewhere = 0, use_query_condition_cache = 0;
SET use_statistics_for_part_pruning = 0, use_skip_indexes = 0, log_queries = 1;

CREATE TABLE vrow_active (k UInt64, probe UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES vrow_active;
INSERT INTO vrow_active SELECT number, number FROM numbers(32768);
INSERT INTO vrow_active SELECT number + 32768, number FROM numbers(32768);
INSERT INTO vrow_active SELECT number + 65536, number FROM numbers(32768);
INSERT INTO vrow_active SELECT number + 98304, number FROM numbers(32768);

-- An active stream can buffer with a zero speculative window. A large answer
-- spans many small chunks and must leave the later disjoint streams unread.
SELECT groupArray(k) = range(0, 10000, 2)
FROM (SELECT k FROM vrow_active WHERE probe % 2 = 0 ORDER BY k LIMIT 5000)
SETTINGS read_in_order_use_virtual_row_per_block = 0, log_comment = '05137_initial',
         prefer_external_sort_block_bytes = 65536;

-- Per-block announcements must preserve every chunk in the active queue.
SELECT groupArray(k) = range(0, 10000, 2)
FROM (SELECT k FROM vrow_active WHERE probe % 2 = 0 ORDER BY k LIMIT 5000)
SETTINGS read_in_order_use_virtual_row_per_block = 1, read_in_order_virtual_row_block_interval = 1, log_comment = '05137_per_block',
         prefer_external_sort_block_bytes = 0;

-- A stream the merge has not reached stops buffering once the streams before it cover the limit.
-- Part 0 has no matching rows, part 1 has 64, every row of part 2 matches, part 3 has 64. The merge
-- reads parts 0 and 1 to the end and takes the rest from part 2. Part 3 is read ahead, and must not be
-- read to its end.
SELECT count()
FROM
(
    SELECT k FROM vrow_active
    WHERE multiIf(bitShiftRight(k, 15) = 0, 0, bitShiftRight(k, 15) = 2, 1, probe % 512 = 0)
    ORDER BY k LIMIT 100
)
SETTINGS max_threads = 1, read_in_order_virtual_row_prefetch_window = 3, read_in_order_use_virtual_row_per_block = 0,
         log_comment = '05137_limit_covered';

SYSTEM FLUSH LOGS query_log;
SELECT count() = 2 AND max(read_rows) <= 10240
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('05137_initial', '05137_per_block') AND event_date >= today() - 1;

SELECT count() = 1 AND max(read_rows) < 80000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment = '05137_limit_covered' AND event_date >= today() - 1;

-- Exhaust the first stream, then drain queued rows from later streams. Each
-- stream may stop after its own limit, while the merge applies the global limit.
SELECT groupArray(k) = arraySlice(range(0, 131072, 16), 1, 5000)
FROM (SELECT k FROM vrow_active WHERE probe % 16 = 0 ORDER BY k LIMIT 5000)
SETTINGS read_in_order_use_virtual_row_per_block = 1, read_in_order_virtual_row_block_interval = 1;

SELECT groupArray(k) = arraySlice(range(0, 131072, 16), 1, 5000)
FROM (SELECT k FROM vrow_active WHERE probe % 16 = 0 ORDER BY k LIMIT 5000)
SETTINGS read_in_order_use_virtual_row_per_block = 1, read_in_order_virtual_row_block_interval = 1, read_in_order_virtual_row_prefetch_window = 2;

-- Removing the limit must drain the complete contents of all stream queues.
SELECT groupArray(k) = range(0, 131072, 16)
FROM (SELECT k FROM vrow_active WHERE probe % 16 = 0 ORDER BY k)
SETTINGS read_in_order_use_virtual_row_per_block = 1, read_in_order_virtual_row_block_interval = 1;

SELECT groupArray(k) = range(0, 131072, 16)
FROM (SELECT k FROM vrow_active WHERE probe % 16 = 0 ORDER BY k)
SETTINGS read_in_order_use_virtual_row_per_block = 1, read_in_order_virtual_row_block_interval = 1, read_in_order_use_buffering = 0,
         read_in_order_virtual_row_prefetch_window = 2;

DROP TABLE vrow_active;
