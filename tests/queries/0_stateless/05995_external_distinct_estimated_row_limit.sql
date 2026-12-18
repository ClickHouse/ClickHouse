-- https://github.com/ClickHouse/ClickHouse/issues/135977
SET query_plan_convert_distinct_to_aggregation = 0;

-- Once `DISTINCT` spills, `max_rows_in_distinct` is held against an estimate of the distinct rows read so far.
-- `DISTINCT` over an endless input such as `system.numbers` never spills, so it checks the limit in memory.
SET max_bytes_ratio_before_external_distinct = 0, max_bytes_before_external_distinct = 1, max_untracked_memory = 0;
SET optimize_distinct_in_order = 0, enable_parallel_replicas = 0, allow_parallel_distinct = 1;
SET max_block_size = 10, max_rows_in_distinct = 25, distinct_overflow_mode = 'throw';
-- Without the early stop, reading `system.numbers` stops only at this limit, with `TOO_MANY_ROWS`.
SET max_rows_to_read = 1000, read_overflow_mode = 'throw';

SELECT count() FROM (SELECT DISTINCT number FROM system.numbers) SETTINGS max_threads = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT count() BETWEEN 25 AND 30 FROM (SELECT DISTINCT number FROM system.numbers) SETTINGS max_threads = 1, distinct_overflow_mode = 'break';
SELECT count() FROM (SELECT DISTINCT [number] FROM system.numbers) SETTINGS max_threads = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
-- 'break' stops once the limit is reached, like the in-memory path, also under a smaller `LIMIT`.
SELECT count() FROM (SELECT DISTINCT materialize(toUInt64(7)) FROM system.numbers) SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break';
SELECT count() FROM (SELECT DISTINCT number FROM system.numbers LIMIT 20) SETTINGS max_threads = 1, distinct_overflow_mode = 'break';

-- Parallel partitions add up their counts: the shared count throws near 400 distinct rows, while a count per
-- partition would read about 4 x 400 rows first and hit `max_rows_to_read`.
SELECT countIf(explain LIKE '%ScatterByPartitionTransform%') > 0, countIf(explain LIKE '%DistinctLimitsCheckingTransform%') > 0
FROM (EXPLAIN PIPELINE SELECT DISTINCT number FROM system.numbers_mt SETTINGS max_threads = 4);
SELECT count() FROM (SELECT DISTINCT number FROM system.numbers_mt) SETTINGS max_threads = 4, max_rows_in_distinct = 400; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Reaching the limit exactly is permitted: repeated keys, `-0.` and `0.`, and `NULL`s count once.
SELECT count() FROM (SELECT DISTINCT number % 25 FROM numbers(1000)) SETTINGS max_threads = 1;
SELECT count() FROM (SELECT DISTINCT number % 25 FROM numbers_mt(1000)) SETTINGS max_threads = 4;
SELECT count() FROM (SELECT DISTINCT [number % 25] FROM numbers(1000)) SETTINGS max_threads = 1;
SELECT count() FROM (SELECT DISTINCT if(number % 3 = 0, NULL, if(number % 3 = 1, -0., 0.)) FROM numbers(1000)) SETTINGS max_threads = 1, max_rows_in_distinct = 2;
