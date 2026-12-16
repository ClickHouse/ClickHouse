SET enable_analyzer = 1, parallel_replicas_plan_based = 0;

-- The subquery opts into caching independently of its enclosing query.
SELECT * FROM (SELECT sum(number) FROM numbers(100) SETTINGS use_query_cache = 1, read_overflow_mode = 'break'); -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }
SELECT * FROM (SELECT 1 FROM numbers(1) SETTINGS use_query_cache = 1) SETTINGS result_overflow_mode = 'break'; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

-- The outer read limit still applies even when the subquery overrides both settings.
SELECT * FROM
(
    SELECT sum(number) FROM numbers(10000)
    SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
)
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'break', max_block_size = 100; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

-- The same check applies when the cache entry covers the whole set operation.
SELECT sum(x) FROM
(
    SELECT number AS x FROM numbers(10000)
    UNION ALL
    SELECT toUInt64(0) AS x FROM numbers(1) SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
)
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'break'; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

-- Without the outer limit the same subquery must see all rows.
SELECT * FROM
(
    SELECT sum(number) FROM numbers(10000)
    SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
)
SETTINGS max_block_size = 100;

-- A read-only cache cannot store a partial result.
SELECT * FROM (SELECT 1 FROM numbers(1) SETTINGS use_query_cache = 1, read_overflow_mode = 'break')
SETTINGS enable_writes_to_query_cache = 0, enable_writes_to_query_cache_on_disk = 0;

-- An inherited estimated execution time limit is enforced only with 'throw', so it cannot truncate the result.
SELECT * FROM (SELECT 1 FROM numbers(1) SETTINGS use_query_cache = 1, timeout_overflow_mode = 'throw', max_estimated_execution_time = 0)
SETTINGS max_execution_time = 0, max_estimated_execution_time = 1, timeout_overflow_mode = 'break';

-- A nested uncached query can stop at its own limit, which counts the progress of the whole query, including the join's other input.
SELECT sum(s) FROM
(
    SELECT sum(number) AS s
    FROM (SELECT number FROM numbers(10000) SETTINGS max_rows_to_read = 1000, read_overflow_mode = 'break')
    SETTINGS use_query_cache = 1
) AS a
CROSS JOIN (SELECT sum(number) AS t FROM numbers(2000)) AS b; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

-- The same applies to an uncached arm of a cached set operation.
SELECT * FROM
(
    SELECT sum(x) FROM
    (
        SELECT number AS x FROM numbers(10000) SETTINGS max_rows_to_read = 1000, read_overflow_mode = 'break'
        UNION ALL
        SELECT toUInt64(0) AS x
    )
    SETTINGS use_query_cache = 1
); -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

-- A remote leaf can stop at `max_execution_time_leaf` and return a partial result.
SELECT * FROM (SELECT 1 FROM numbers(1) SETTINGS use_query_cache = 1, timeout_overflow_mode_leaf = 'break'); -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }
SELECT 1 SETTINGS use_query_cache = 1, timeout_overflow_mode_leaf = 'break'; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

-- The top-level cache must check nested queries too: a nested read limit can count the progress of an input that a later run reads from the cache.
SELECT sum(s) FROM
(
    SELECT sum(number) AS s
    FROM (SELECT number FROM numbers(10000) SETTINGS max_rows_to_read = 1000, read_overflow_mode = 'break')
) AS a
CROSS JOIN (SELECT sum(number) AS t FROM numbers(2000)) AS b
SETTINGS use_query_cache = 1; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }
