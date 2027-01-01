-- `WITH FILL` keeps the repeated column in the sort description. The per-stream `LIMIT BY` must still use both of its columns.

SET max_threads = 4, max_block_size = 1000;

SELECT count(), uniqExact(a, b)
FROM (SELECT number % 2 AS a, number % 100 AS b FROM numbers_mt(100000) ORDER BY a WITH FILL, a, b LIMIT 1 BY a, b)
SETTINGS query_plan_push_limit_by_into_sort = 0;

SELECT count(), uniqExact(a, b)
FROM (SELECT number % 2 AS a, number % 100 AS b FROM numbers_mt(100000) ORDER BY a WITH FILL, a, b LIMIT 1 BY a, b)
SETTINGS query_plan_push_limit_by_into_sort = 1;

-- The optimization applies to this query.
SELECT count()
FROM (EXPLAIN actions = 1 SELECT number % 2 AS a, number % 100 AS b FROM numbers_mt(100000) ORDER BY a WITH FILL, a, b LIMIT 1 BY a, b
    SETTINGS query_plan_push_limit_by_into_sort = 1)
WHERE explain LIKE '%Per-stream LIMIT BY columns: %';
