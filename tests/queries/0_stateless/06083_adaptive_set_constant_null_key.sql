-- With `transform_null_in = 0`, a row with `NULL` in its key is not a key of the set. A key column that holds only
-- `NULL` puts `NULL` into the key of every row, so the set stays empty, and the build stops each stream after its
-- first rows: the subquery never reaches the row at which it throws. With `transform_null_in = 1`, `NULL` is a value,
-- so the build reads every row. Each count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT 'transform_null_in = 0', count() FROM numbers(10)
WHERE (number, NULL) IN (SELECT number, CAST(NULL AS Nullable(UInt8)) FROM numbers(10000000) WHERE throwIf(number = 9999999) = 0)
SETTINGS transform_null_in = 0;

SELECT 'transform_null_in = 1', count() FROM numbers(10)
WHERE (number, NULL) IN (SELECT number, CAST(NULL AS Nullable(UInt8)) FROM numbers(100000))
SETTINGS transform_null_in = 1;
