-- Random settings limits: query_plan_optimize_join_order_randomize=(0, 0)

-- A hash join checks `max_rows_in_join` and `max_bytes_in_join` after each right block, with or without a spill threshold.
-- With `break`, each build stream stops after its own block that reaches the limit.

SET join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Gi';
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;
SET max_block_size = 8192, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;

SET join_overflow_mode = 'break';

SET max_rows_in_join = 100000;
-- 12 blocks of 8192 rows stay under the limit, and the join stops after the 13th. With four streams, each of the other three
-- joins one more block before it stops.
SELECT 'rows, no spill threshold', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0;
SELECT 'rows, one stream', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1;
SELECT 'rows, four streams', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 4;
-- `break` stops at the limit itself: 12 blocks reach a limit of 98304 rows.
SELECT 'rows, limit at a block end', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_rows_in_join = 98304;

SET max_rows_in_join = 0, max_bytes_in_join = '8Mi';
SELECT 'bytes, no spill threshold', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0;
SELECT 'bytes, one stream', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1;
SELECT 'bytes, four streams', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 4;

-- The block that reaches the limit also takes the join past a threshold of 14 MB, so the join moves to disk. The streams
-- still stop as they would in memory: four streams join 17 to 20 blocks in all. A bucket of `grace_hash` stops at the same
-- block and does not split: it joins all 17 blocks.
SELECT 'bytes, moved to disk, one stream', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 14000000;
SELECT 'bytes, moved to disk, four streams', count() BETWEEN 139264 AND 163840 FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 4, max_bytes_before_external_join = 14000000;
SELECT 'bytes, grace bucket past the threshold', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 1, max_threads = 1, max_bytes_before_external_join = 14000000;

-- Limits the join never reaches: rounds of repeated keys insert with four workers while blocks arrive.
SELECT 'far limits, repeated keys, four streams', count() FROM (SELECT number AS k FROM numbers(200000)) AS l LEFT SEMI JOIN (SELECT number % 50000 AS k FROM numbers_mt(900000)) AS r USING (k) SETTINGS max_threads = 4, max_rows_in_join = 10000000000, max_bytes_in_join = 10000000000;

-- Tables that grow as the keys come stay under the limit; tables sized for all the keys up front would take 8 MiB.
SET join_overflow_mode = 'throw', max_bytes_in_join = 6000000;
SELECT 'throw, four streams', count() FROM (SELECT number AS k FROM numbers(120320)) AS l INNER JOIN (SELECT number AS k FROM numbers(120320)) AS r USING (k) SETTINGS max_threads = 4;

-- `max_bytes_in_join` counts the row lists of an `ALL` join with a fixed map: 1M rows of 10 `UInt8` keys need more than 7 MB.
SET max_bytes_in_join = 7000000, max_block_size = 65536;
SELECT count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 4; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SET join_overflow_mode = 'break';
SELECT 'fixed map, no spill threshold', count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0;
SELECT 'fixed map, one stream', count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1;
