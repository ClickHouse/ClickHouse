-- Tags: long, no-tsan
-- no-tsan: too slow with this many rows

-- A hash join sizes its hash tables before it inserts the keys. With this spill threshold, the tables fit only in the Robin Hood
-- mode at 83% of their cells, and the inserts must not grow them. The hash function spreads these keys unevenly, so some inserts
-- move many cells. The join must still fill the tables up to the limit of that mode instead of spilling to disk.
SELECT count()
FROM (SELECT toInt64(number) AS a, toInt64(number) AS b FROM numbers(1000)) AS l
INNER JOIN (SELECT toInt64(number % 5000) AS a, toInt64(intDiv(number, 5000)) AS b FROM numbers_mt(28000000)) AS r
ON l.a = r.a AND l.b = r.b
SETTINGS enable_robin_hood_hash_for_joins = 1, max_bytes_before_external_join = 1700000000, max_bytes_ratio_before_external_join = 0,
    join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', parallel_hash_join_threshold = 0,
    query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0, enable_join_runtime_filters = 0,
    collect_hash_table_stats_during_joins = 0, max_bytes_in_join = 0, max_rows_in_join = 0, max_threads = 4, max_block_size = 65409,
    max_memory_usage = 0, max_rows_to_read = 0, enable_parallel_replicas = 0, log_comment = '06492_join';

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] AS spilled, ProfileEvents['RobinHoodHashTableFallbacks'] AS fallbacks
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06492_join';
