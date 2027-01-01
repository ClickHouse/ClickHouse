-- A join that compacts or compresses its stored right blocks must not split a column that the block holds twice:
-- one copy of the columns fits `max_bytes_in_join` below, two do not.

SET enable_parallel_replicas = 0, query_plan_join_swap_table = 0, max_threads = 1;

SELECT count(), sum(r.v), sum(r.k) FROM numbers(2) AS l
CROSS JOIN (SELECT number AS v, number AS k FROM numbers(1900000)) AS r
SETTINGS max_block_size = 65536, max_bytes_in_join = 18000000, cross_join_min_rows_to_compress = 0,
    cross_join_min_bytes_to_compress = 0, log_comment = '06573_shrink';

-- The values do not compress.
SELECT count(), sum(r.v), sum(r.k) FROM numbers(2) AS l
CROSS JOIN (SELECT sipHash64(number) AS v, v AS k FROM numbers(1900000)) AS r
SETTINGS max_block_size = 65536, max_bytes_in_join = 18000000, cross_join_min_rows_to_compress = 1,
    cross_join_min_bytes_to_compress = 0, log_comment = '06573_compress';

-- A constant join near the limit spills instead of failing.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ExternalJoinWritePart'] = 0 AS in_memory
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06573_shrink', '06573_compress')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;
