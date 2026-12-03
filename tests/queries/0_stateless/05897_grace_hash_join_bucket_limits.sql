-- A grace hash join with a spill threshold checks `max_rows_in_join` while it reads the right side. Once the bucket in
-- memory reaches the limit, `break` stops reading the right side, and `throw` fails the query.

SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 4;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Gi';
SET query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, max_block_size = 8192;

SELECT 'break', count() > 0
FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS max_rows_in_join = 10000, join_overflow_mode = 'break', max_threads = 1, log_comment = '05897_break';

SELECT 'throw', count()
FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS max_rows_in_join = 10000, join_overflow_mode = 'throw', max_threads = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SYSTEM FLUSH LOGS query_log;

-- Reading stops once the bucket in memory reaches the limit: far fewer than the million right rows are read.
SELECT 'break read', read_rows < 500000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05897_break';
