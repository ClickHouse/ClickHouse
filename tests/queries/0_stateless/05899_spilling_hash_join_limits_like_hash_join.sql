-- Random settings limits: query_plan_optimize_join_order_randomize=(0, 0)

-- A hash join checks `max_rows_in_join` and `max_bytes_in_join` when a build round has inserted its blocks, with or
-- without a spill threshold. A round runs once the next one could reach a limit. With `break`, a round that reached the
-- limit stops each build stream that had a block in it, and a stream that had none stores one more block and then stops.
-- Concurrent stores can keep using the previous byte estimate until the stream refreshing it finishes.

SET join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Gi';
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;
SET max_block_size = 8192, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;

SET join_overflow_mode = 'break';

SET max_rows_in_join = 100000;
-- 12 blocks of 8192 rows stay under the limit, and one stream stops after the 13th. Four streams stop after 13 to 16 blocks.
SELECT 'rows, no spill threshold', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0;
SELECT 'rows, one stream', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1;
SELECT 'rows, four streams', count() BETWEEN 106496 AND 131072 AND uniqExact(k) = count()
FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k)
SETTINGS max_threads = 4, log_comment = '05899_break_rows_four_streams';
-- `break` stops at the limit itself: 12 blocks reach a limit of 98304 rows.
SELECT 'rows, limit at a block end', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_rows_in_join = 98304;

SET max_rows_in_join = 0, max_bytes_in_join = '8Mi';
SELECT 'bytes, no spill threshold', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0;
SELECT 'bytes, one stream', count()
FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k)
SETTINGS max_threads = 1, log_comment = '05899_break_bytes_one_stream';
WITH (
    SELECT count()
    FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k)
    SETTINGS max_threads = 1) AS one_stream
SELECT 'bytes, four streams', count() < 1000000 AND count() >= one_stream - 8192 AND uniqExact(k) = count()
FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k)
SETTINGS max_threads = 4;

SELECT throwIf(count() != 4 * 8192 OR uniqExact(number) != count(), 'Expected one build block per stream')
FROM numbers(65536) AS l INNER JOIN numbers(65536) AS r USING (number)
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_in_join = 65536
FORMAT Null;

-- With a spill threshold of 14 MB, once growing the hash tables would take the join to half of it, the tables switch to the
-- Robin Hood mode instead of growing, and fill up to 90 percent. The join then reaches 8 MiB only when the tables must grow,
-- and it never moves to disk. A bucket of `grace_hash` checks the limit at the end of its rounds too.
SELECT 'bytes, spill threshold, one stream', count()
FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k)
SETTINGS max_threads = 1, max_bytes_before_external_join = 14000000, enable_robin_hood_hash_under_memory_pressure = 1,
    log_comment = '05899_break_bytes_spill_threshold_one_stream';
WITH (
    SELECT count()
    FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k)
    SETTINGS max_threads = 1, max_bytes_before_external_join = 14000000, enable_robin_hood_hash_under_memory_pressure = 1) AS one_stream
SELECT 'bytes, spill threshold, four streams', count() < 1000000 AND count() >= one_stream - 8192 AND uniqExact(k) = count()
FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k)
SETTINGS max_threads = 4, max_bytes_before_external_join = 14000000, enable_robin_hood_hash_under_memory_pressure = 1;
SELECT 'bytes, grace bucket past the threshold', count() FROM (SELECT number AS k FROM numbers(1000000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r USING (k) SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 1, max_threads = 1, max_bytes_before_external_join = 14000000;

-- Limits the join never reaches: rounds of repeated keys insert with four workers while blocks arrive. Such a round runs
-- only once 1048576 rows wait.
SELECT 'far limits, repeated keys, four streams', count() FROM (SELECT number AS k FROM numbers(200000)) AS l LEFT SEMI JOIN (SELECT number % 50000 AS k FROM numbers_mt(2000000)) AS r USING (k) SETTINGS max_threads = 4, max_rows_in_join = 10000000000, max_bytes_in_join = 10000000000;

-- Tables that grow as the keys come stay under the limit; tables sized for all the keys up front would take 8 MiB.
SET join_overflow_mode = 'throw', max_bytes_in_join = 6000000;
SELECT 'throw, four streams', count() FROM (SELECT number AS k FROM numbers(120320)) AS l INNER JOIN (SELECT number AS k FROM numbers(120320)) AS r USING (k) SETTINGS max_threads = 4;

-- `max_bytes_in_join` counts the row lists of an `ALL` join with a fixed map: 1M rows of 10 `UInt8` keys need more than 7 MB.
SET max_bytes_in_join = 7000000, max_block_size = 65536;
SELECT count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 4; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
-- With `break`, the join stops at the end of the round that reached the limit.
SET join_overflow_mode = 'break';
SELECT 'fixed map, no spill threshold', count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0;
SELECT 'fixed map, one stream', count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1;

-- A round that could reach `max_bytes_in_join` lets the tables grow as the keys come, but only to a size that the spill
-- threshold and the memory limit have room for. Grown for 150000 keys, the table would take 1048576 cells: the join would
-- go past 12 MB and the query past its memory limit. So it stays smaller, and the join stays in memory below its threshold.
SELECT 'bytes, tables grow only to what the limits have room for', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(150000)) AS l INNER ALL JOIN (SELECT number AS k, number AS v FROM numbers(150000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 65409, max_rows_in_join = 0, max_bytes_in_join = 7000000,
    max_bytes_before_external_join = 12000000, grace_hash_join_initial_buckets = 1, max_memory_usage = 20000000,
    log_comment = '05899_grown_tables_memory_limit';
SELECT 'bytes, tables grow only to what the spill threshold has room for', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(150000)) AS l INNER ALL JOIN (SELECT number AS k, number AS v FROM numbers(150000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 65409, max_rows_in_join = 0, max_bytes_in_join = 7000000,
    max_bytes_before_external_join = 12000000, grace_hash_join_initial_buckets = 1, max_memory_usage = 0,
    log_comment = '05899_grown_tables_threshold';

-- A join that stops at a `break` limit counts `OverflowBreak`. A four-stream bytes query also counts the one of its `WITH`
-- clause, so the one-stream queries that those repeat are checked instead.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['OverflowBreak'] = 1
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '05899_break_')
ORDER BY log_comment;

-- What the join holds if it switches, and the peak of the query, stay below the threshold.
SELECT log_comment, ProfileEvents['JoinSpillingHashJoinBytesAtSwitch'] < 12000000, memory_usage < 12000000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '05899_grown_')
ORDER BY log_comment;
