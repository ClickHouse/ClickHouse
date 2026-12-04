-- `max_bytes_in_join` counts the row lists of an `ALL` join with a fixed map: 1M rows of 10 `UInt8` keys need more than 7 MB
-- with or without a spill threshold.

SET join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, max_block_size = 65536;
SET max_bytes_in_join = 7000000;

SET join_overflow_mode = 'throw';
SELECT count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = '1Gi'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 4, max_bytes_before_external_join = '1Gi'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SET join_overflow_mode = 'break';
SELECT 'no spill threshold', count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = 0;
SELECT 'spill threshold', count() FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ALL INNER JOIN (SELECT toUInt8(number % 10) AS k FROM numbers(1000000)) AS r USING (k) SETTINGS max_threads = 1, max_bytes_before_external_join = '1Gi';
