SET enable_analyzer = 1, parallel_replicas_plan_based = 0, max_threads = 1, max_block_size = 100;
SET use_query_cache = 0, query_cache_min_query_runs = 0, query_cache_min_query_duration = 0, query_cache_tag = '06192';

-- The inner settings are identical throughout. The outer limit stops the read after the first block.
SELECT * FROM
(
    SELECT sum(number) FROM numbers(10000)
    SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
)
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'break';

-- Changing only the outer overflow mode must still raise the exception.
SELECT * FROM
(
    SELECT sum(number) FROM numbers(10000)
    SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
)
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'throw'; -- { serverError TOO_MANY_ROWS }

-- Changing the limit with the same overflow mode allows more blocks through.
SELECT * FROM
(
    SELECT sum(number) FROM numbers(10000)
    SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
)
SETTINGS max_rows_to_read = 1000, read_overflow_mode = 'break';

-- Without an outer limit the same subquery must see all rows.
SELECT * FROM
(
    SELECT sum(number) FROM numbers(10000)
    SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
);

-- Session settings separate top-level entries even when the query text stays the same.
SET max_rows_to_read = 10, read_overflow_mode = 'break';
SELECT sum(number) FROM numbers(10000) SETTINGS use_query_cache = 1;
SET read_overflow_mode = 'throw';
SELECT sum(number) FROM numbers(10000) SETTINGS use_query_cache = 1; -- { serverError TOO_MANY_ROWS }
SET max_rows_to_read = 0;
SELECT sum(number) FROM numbers(10000) SETTINGS use_query_cache = 1;
