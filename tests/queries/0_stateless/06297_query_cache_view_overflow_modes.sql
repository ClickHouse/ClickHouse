SET enable_analyzer = 1, analyzer_inline_views = 0, parallel_replicas_plan_based = 0;
SET max_threads = 1, max_block_size = 100, join_algorithm = 'hash', query_plan_join_swap_table = 'false';
SET use_query_cache = 0, query_cache_tag = '06297_view_overflow', query_cache_min_query_runs = 0;

DROP VIEW IF EXISTS v_06297;
CREATE VIEW v_06297 AS
    SELECT number FROM numbers(10000)
    SETTINGS max_rows_to_read = 1000, read_overflow_mode = 'break';

-- The view runs in a separate plan. Its read limit counts rows from the other side of the join too.
SELECT sum(s)
FROM (SELECT sum(number) AS s FROM v_06297 SETTINGS use_query_cache = 1) AS a
CROSS JOIN (SELECT sum(number) AS t FROM numbers(2000)) AS b; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

-- Disabling writes in one input does not make it safe to cache the whole query.
SELECT sum(number) FROM (SELECT number FROM v_06297 SETTINGS enable_writes_to_query_cache = 0)
SETTINGS use_query_cache = 1; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

-- The initial member of a recursive CTE also plans its view separately.
WITH RECURSIVE cte AS
(
    SELECT sum(number) AS s FROM v_06297
    UNION ALL
    SELECT s + 1 FROM cte WHERE s < 1
)
SELECT sum(s) FROM cte SETTINGS use_query_cache = 1; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

-- Compare a read-only cache lookup with a fresh execution of the same subquery.
SET enable_writes_to_query_cache = 0, enable_writes_to_query_cache_on_disk = 0;
SELECT * FROM (SELECT sum(number) AS s FROM v_06297 SETTINGS use_query_cache = 1);
SET enable_reads_from_query_cache = 0, enable_reads_from_query_cache_on_disk = 0;
SELECT * FROM (SELECT sum(number) AS s FROM v_06297 SETTINGS use_query_cache = 1);

DROP VIEW v_06297;
