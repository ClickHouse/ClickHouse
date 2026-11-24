-- Compare multi-round parallel hash join builds against serial builds without spilling.

CREATE VIEW right_rows AS
SELECT toUInt32(if(number < 262144, number % 1000, number % 2000)) AS k, toUInt32(number) AS v, toUInt32(k * 7 + 3) AS w
FROM numbers(524288);

CREATE VIEW left_keys AS SELECT toUInt32(number + 500) AS k FROM numbers(2500);

-- `max_bytes_before_external_join` fits building one right block per round in memory, but not scattering all blocks at once.
SELECT 'inner all, grouped', multiIf(l.k = 0, 'right only', l.k >= 2000, 'left only', l.k < 1000, 'repeated key', 'new key') AS rows_of,
    count(), sum(r.v), sum(cityHash64(l.k, r.k, r.v))
FROM left_keys AS l INNER ALL JOIN right_rows AS r ON l.k = r.k
GROUP BY rows_of ORDER BY rows_of
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_bytes_before_external_join = 18700000,
    max_bytes_ratio_before_external_join = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0,
    max_block_size = 8192, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    parallel_hash_join_threshold = 0, max_rows_in_join = 0, max_bytes_in_join = 0, join_use_nulls = 0,
    collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, log_comment = 'inner_all_grouped';

SELECT 'inner all, serial', multiIf(l.k = 0, 'right only', l.k >= 2000, 'left only', l.k < 1000, 'repeated key', 'new key') AS rows_of,
    count(), sum(r.v), sum(cityHash64(l.k, r.k, r.v))
FROM left_keys AS l INNER ALL JOIN right_rows AS r ON l.k = r.k
GROUP BY rows_of ORDER BY rows_of
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0, max_rows_in_join = 0, max_bytes_in_join = 0, join_use_nulls = 0,
    collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, log_comment = 'inner_all_serial';

SELECT 'full all, grouped', multiIf(l.k = 0, 'right only', l.k >= 2000, 'left only', l.k < 1000, 'repeated key', 'new key') AS rows_of,
    count(), sum(r.v), sum(cityHash64(l.k, r.k, r.v))
FROM left_keys AS l FULL ALL JOIN right_rows AS r ON l.k = r.k
GROUP BY rows_of ORDER BY rows_of
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_bytes_before_external_join = 18700000,
    max_bytes_ratio_before_external_join = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0,
    max_block_size = 8192, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    parallel_hash_join_threshold = 0, max_rows_in_join = 0, max_bytes_in_join = 0, join_use_nulls = 0,
    collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, log_comment = 'full_all_grouped';

SELECT 'full all, serial', multiIf(l.k = 0, 'right only', l.k >= 2000, 'left only', l.k < 1000, 'repeated key', 'new key') AS rows_of,
    count(), sum(r.v), sum(cityHash64(l.k, r.k, r.v))
FROM left_keys AS l FULL ALL JOIN right_rows AS r ON l.k = r.k
GROUP BY rows_of ORDER BY rows_of
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0, max_rows_in_join = 0, max_bytes_in_join = 0, join_use_nulls = 0,
    collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, log_comment = 'full_all_serial';

-- Waiting right rows reach `max_rows_in_join` and trigger early build rounds, but the 2000 distinct keys stay below the limit.
SELECT 'inner all, early', multiIf(l.k = 0, 'right only', l.k >= 2000, 'left only', l.k < 1000, 'repeated key', 'new key') AS rows_of,
    count(), sum(r.v), sum(cityHash64(l.k, r.k, r.v))
FROM left_keys AS l INNER ALL JOIN right_rows AS r ON l.k = r.k
GROUP BY rows_of ORDER BY rows_of
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0,
    max_block_size = 8192, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    parallel_hash_join_threshold = 0, max_rows_in_join = 65536, max_bytes_in_join = 0, join_overflow_mode = 'throw',
    join_use_nulls = 0, collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, log_comment = 'inner_all_early';

-- Repeated keys in the first half trigger early `ANY` build rounds before the new keys arrive.
SELECT 'left any, early', multiIf(l.k = 0, 'right only', l.k >= 2000, 'left only', l.k < 1000, 'repeated key', 'new key') AS rows_of,
    count(), sum(r.w), sum(cityHash64(l.k, r.k, r.w))
FROM left_keys AS l LEFT ANY JOIN right_rows AS r ON l.k = r.k
GROUP BY rows_of ORDER BY rows_of
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0,
    max_block_size = 8192, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    parallel_hash_join_threshold = 0, max_rows_in_join = 0, max_bytes_in_join = 0, join_any_take_last_row = 0,
    join_use_nulls = 0, collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, log_comment = 'left_any_early';

SELECT 'left any, serial', multiIf(l.k = 0, 'right only', l.k >= 2000, 'left only', l.k < 1000, 'repeated key', 'new key') AS rows_of,
    count(), sum(r.w), sum(cityHash64(l.k, r.k, r.w))
FROM left_keys AS l LEFT ANY JOIN right_rows AS r ON l.k = r.k
GROUP BY rows_of ORDER BY rows_of
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0, max_rows_in_join = 0, max_bytes_in_join = 0, join_any_take_last_row = 0,
    join_use_nulls = 0, collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, log_comment = 'left_any_serial';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['HashJoinBuildRounds'] > 1 AS several_rounds, ProfileEvents['HashJoinBuildPartitions'] AS partitions,
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] AS switched_to_grace, ProfileEvents['ExternalJoinWritePart'] AS files_written,
    ProfileEvents['HashJoinBuiltWithParallelLayout'] AS parallel, ProfileEvents['HashJoinBuiltWithSerialLayout'] AS serial
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('inner_all_grouped', 'inner_all_serial', 'full_all_grouped', 'full_all_serial', 'inner_all_early',
        'left_any_early', 'left_any_serial')
ORDER BY log_comment;

DROP VIEW left_keys;
DROP VIEW right_rows;
