-- `max_rows_in_join` triggers an early build on repeated keys, and the distinct keys that follow grow the tables past `max_bytes_before_external_join`.

CREATE VIEW right_rows AS
SELECT toUInt32(if(number < 262144, number % 1000, number)) AS k, toUInt32(number) AS v
FROM numbers(524288);

CREATE VIEW left_keys AS SELECT toUInt32(number * 3) AS k FROM numbers(300000);

SELECT 'early build, spilled', count(), sum(r.v), sum(cityHash64(l.k, r.k, r.v))
FROM left_keys AS l INNER ALL JOIN right_rows AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_bytes_before_external_join = 20500000,
    max_bytes_ratio_before_external_join = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0,
    max_block_size = 8192, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    parallel_hash_join_threshold = 0, max_rows_in_join = 270000, max_bytes_in_join = 0, join_overflow_mode = 'throw',
    join_use_nulls = 0, collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, log_comment = '05875_early_spilled';

SELECT 'serial', count(), sum(r.v), sum(cityHash64(l.k, r.k, r.v))
FROM left_keys AS l INNER ALL JOIN right_rows AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0, max_rows_in_join = 0, max_bytes_in_join = 0, join_use_nulls = 0,
    collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0;

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['HashJoinBuildPartitions'] AS partitions,
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] AS switched_to_grace
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05875_early_spilled';

DROP VIEW left_keys;
DROP VIEW right_rows;
