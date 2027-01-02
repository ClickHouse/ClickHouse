-- `OFFSET` and `LIMIT` copy the columns of a query result preview, which may need more memory than
-- the result of the query: such an error must drop the preview, not fail the query.
-- Every preview holds all 1000 groups with long strings, while the result is empty.

SET max_threads = 1, max_block_size = 65536, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0;
SET query_result_previews = 1, query_result_previews_min_interval_ms = 0;
SET max_memory_usage = 157286400;

SELECT repeat('x', 100000 + c) AS s
FROM (SELECT number % 1000 AS k, count() AS c FROM numbers(131072) GROUP BY k HAVING c < 100)
OFFSET 500
FORMAT Null;

SELECT 'offset';

SELECT repeat('x', 100000 + c) AS s
FROM (SELECT number % 1000 AS k, count() AS c FROM numbers(131072) GROUP BY k HAVING c < 100)
LIMIT 500
SETTINGS query_plan_push_down_limit = 0
FORMAT Null;

SELECT 'limit';
