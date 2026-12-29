-- Random settings limits: query_plan_optimize_join_order_randomize=(0, 0)

-- A round checks its tables against the spill threshold before it allocates them. The last query shows which joins switched to
-- `grace_hash`, which wrote to disk, and that each switch came below the threshold. `HashJoinBuildRounds` also counts the rounds of
-- `grace_hash` buckets.
SET max_threads = 1, max_block_size = 65536, query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
SET max_bytes_ratio_before_external_join = 0, join_algorithm = 'hash', hash_join_layout = 'serial';
SET grace_hash_join_initial_buckets = 1, collect_hash_table_stats_during_joins = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;

-- A refused block contains newer duplicates. Replay it after the older blocks for both policies.
CREATE VIEW build_rows AS
    SELECT if(number < 65536, number % 1024, number - 65536) AS k, intDiv(number, 65536) AS v
    FROM numbers(131072);

SELECT 'first', count(), sum(v) FROM numbers(1024) AS l ANY INNER JOIN build_rows AS r ON l.number = r.k
SETTINGS max_bytes_before_external_join = 2000000, join_any_take_last_row = 0, log_comment = 'round_first';

SELECT 'last', count(), sum(v) FROM numbers(1024) AS l ANY INNER JOIN build_rows AS r ON l.number = r.k
SETTINGS max_bytes_before_external_join = 2000000, join_any_take_last_row = 1, log_comment = 'round_last';

DROP VIEW build_rows;

-- The second nullable key has no nulls. The shared null map should fit under the threshold.
SELECT 'null_map', count() FROM (SELECT toNullable(toUInt8(number % 256)) AS a, toNullable(toUInt8(number % 251)) AS b FROM numbers(1000)) AS l
FULL JOIN (SELECT if(number % 1000 != 0, NULL, toUInt8(number % 256)) AS a, toNullable(toUInt8(number % 251)) AS b FROM numbers(1000000)) AS r
USING (a, b)
SETTINGS max_block_size = 16384, max_rows_in_join = 100000, max_bytes_before_external_join = 4500000, log_comment = 'round_null_map';

-- The third copy of each key should fit in the existing list without spilling.
SELECT 'third', count(), sum(r.v) FROM (SELECT number AS k FROM numbers(500000)) AS l
ALL INNER JOIN (SELECT number % 500000 AS k, number AS v FROM numbers(1500000)) AS r ON l.k = r.k
SETTINGS max_block_size = 1000000, max_rows_in_join = 900000, max_bytes_before_external_join = 100000000, log_comment = 'round_third';

-- A direct-address table covering the gap between these keys would exceed the join size limit.
SELECT 'conversion', sum(r.v) FROM numbers(1001) AS l LEFT ANY JOIN (SELECT number * 1000 AS k, number + 1 AS v FROM numbers(2)) AS r ON l.number = r.k
SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 10000000, max_bytes_in_join = 65536, enable_join_fixed_hash_table_conversion = 1;

-- 150000 keys in one block fit below the spill threshold. 200000 keys need a larger table than the threshold has room
-- for, so the join switches to `grace_hash` and writes nothing to disk.
SELECT 'growth', count(), sum(r.v) FROM numbers(150000) AS l
ALL INNER JOIN (SELECT number AS k, number AS v FROM numbers(150000)) AS r ON l.number = r.k
SETTINGS max_block_size = 150000, max_bytes_in_join = 8000000, join_overflow_mode = 'break',
    max_bytes_before_external_join = 12000000, enable_join_fixed_hash_table_conversion = 0, log_comment = 'round_growth';

SELECT 'resize', count(), sum(r.v) FROM numbers(200000) AS l
ALL INNER JOIN (SELECT number AS k, number AS v FROM numbers(200000)) AS r ON l.number = r.k
SETTINGS max_block_size = 200000, max_bytes_in_join = 8000000, join_overflow_mode = 'break',
    max_bytes_before_external_join = 12000000, enable_join_fixed_hash_table_conversion = 0, log_comment = 'round_resize';

-- At half of the spill threshold the parts of a two-level table fill up more instead of growing, so the join stays under `max_bytes_in_join`.
SELECT 'smaller_tables', count(), sum(r.v) FROM numbers(1000) AS l
ALL INNER JOIN (SELECT number AS k, number AS v FROM numbers(400000)) AS r ON l.number = r.k
SETTINGS hash_join_layout = 'parallel', max_block_size = 16384, max_bytes_in_join = 18000000, max_bytes_before_external_join = 32000000,
    enable_robin_hood_hash_under_memory_pressure = 1, log_comment = 'round_smaller_tables';

-- The average key is short. The last 1000 keys need a new arena chunk before the table fills.
SELECT 'strings', count(), sum(l.i) FROM
    (SELECT if(number < 1000, concat(repeat('a', 4096), toString(number)), 'x') AS k, number AS i FROM numbers(1001)) AS l
LEFT SEMI JOIN
    (SELECT if(number < 50000, 'x', concat(repeat('a', 4096), toString(number - 50000))) AS k FROM numbers(51000)) AS r
ON l.k = r.k
SETTINGS max_bytes_before_external_join = 5500000, enable_packed_string_keys_in_hash_join = 0, log_comment = 'round_strings';

-- All keys in the first block are `NULL`. Its payload counts toward `max_bytes_in_join`
-- even though the map has no entries. Reading the next block would add 16 matches.
SELECT 'empty_block', sum(length(r.v)) FROM (SELECT toString(number) AS k FROM numbers(48)) AS l
ANY LEFT JOIN
    (SELECT if(number < 8192, NULL, toString(number - 8192)) AS k, repeat('a', if(number < 8192, 512, 1)) AS v FROM numbers(8208)) AS r
ON l.k = r.k
SETTINGS max_block_size = 8192, max_bytes_in_join = 1200000, join_overflow_mode = 'break',
    max_bytes_before_external_join = 20000000, enable_hash_join_row_store = 0;

SYSTEM FLUSH LOGS query_log;
WITH ProfileEvents['JoinSpillingHashJoinBytesAtSwitch'] AS switch_bytes, toUInt64(Settings['max_bytes_before_external_join']) AS threshold
SELECT
    log_comment,
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0 AS switched,
    ProfileEvents['ExternalJoinUncompressedBytes'] > 0 AS spilled,
    if(switched, switch_bytes > 0 AND switch_bytes < threshold, switch_bytes = 0) AS within_limit,
    ProfileEvents['HashJoinBuildRounds'] >= 2 AS several_rounds
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, 'round_')
ORDER BY log_comment;
