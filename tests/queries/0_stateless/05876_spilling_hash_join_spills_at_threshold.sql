-- Tags: no-fasttest
-- no-fasttest: 1M-row joins, about 20 of them, and one of 4M rows.
-- Random settings limits: max_block_size=(65409, 65409); grace_hash_join_initial_buckets=(1, 1); query_plan_optimize_join_order_randomize=(0, 0); query_plan_read_in_order_through_join=(0, 0); enable_join_runtime_filters=(0, 0)

-- A hash join that fits in `max_bytes_before_external_join` stays in memory, and one that does not switches to
-- `GraceHashJoin` before it goes over. The right side (1M unique keys, one payload column) takes about 72 MiB in
-- memory and at most about 90 MiB while it is built, so it fits in 110 MB and not in 30 MB. Every query returns
-- `count()` and `sum()` of a right column: a right block lost or inserted twice while the join switches changes them.

SET join_algorithm = 'hash';
SET max_bytes_ratio_before_external_join = 0;
SET collect_hash_table_stats_during_joins = 0;
SET query_plan_join_swap_table = 'false';
SET enable_robin_hood_hash_for_joins = 0;

SELECT 'serial fits', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'serial', max_threads = 4, max_bytes_before_external_join = 110000000, log_comment = 'spill_at_threshold_serial_fits';

SELECT 'serial spills', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'serial', max_threads = 4, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_serial_spills';

SELECT 'parallel fits', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 110000000, log_comment = 'spill_at_threshold_parallel_fits';

SELECT 'parallel spills', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_parallel_spills';

-- 16 build threads, and a grace bucket that splits while the blocks of the in-memory join are handed over to it.
SELECT 'parallel spills, 16 threads', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 16, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_parallel16_spills';

-- One build thread: the buckets of the parallel layout sit behind one slot.
SELECT 'parallel fits, 1 thread', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 1, max_bytes_before_external_join = 110000000, log_comment = 'spill_at_threshold_parallel1_fits';

SELECT 'parallel spills, 1 thread', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 1, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_parallel1_spills';

-- `grace_hash` splits a bucket only when it would not fit either: one bucket here, so nothing is written to disk.
SELECT 'grace_hash fits', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 4, max_bytes_before_external_join = 110000000, log_comment = 'spill_at_threshold_grace_fits';

SELECT 'grace_hash spills', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 4, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_grace_spills';

-- Four times the rows: the bucket splits several times, and each split leaves it a table sized for the rows it keeps.
SELECT 'grace_hash splits several times', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(4000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(4000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 2, max_bytes_before_external_join = 60000000, log_comment = 'spill_at_threshold_grace_splits';

-- No payload column and 100 MiB: a split keeps about 1.1M keys, more than a reserve capped at the threshold would size the
-- table for, so a table that started smaller would grow 4x to 128 MiB.
SELECT 'grace_hash splits, key only', count(), sum(l.k)
FROM (SELECT number AS k FROM numbers(2200000)) AS l
INNER JOIN (SELECT number AS k FROM numbers(2200000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 104857600, log_comment = 'spill_at_threshold_grace_splits_key_only';

-- One bucket at most, so a block the budget refuses goes in unchecked: the refusal must leave no key that references it.
SELECT 'grace_hash at the bucket limit', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(600000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers(600000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_max_buckets = 1, max_threads = 1, max_bytes_before_external_join = 90000000,
    log_comment = 'spill_at_threshold_grace_bucket_limit';

-- `RIGHT` and `FULL` joins keep the right rows that match nothing, and a condition on both sides keeps a used flag per row.
SELECT 'right fits', count(), sum(r.v), sum(l.k)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
RIGHT JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 110000000, log_comment = 'spill_at_threshold_right_fits';

SELECT 'right spills', count(), sum(r.v), sum(l.k)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
RIGHT JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_right_spills';

SELECT 'full, right condition, spills', count(), sum(r.v), sum(l.k)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
FULL JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k AND r.v % 2 = 0
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_full_right_cond_spills';

SELECT 'full, mixed condition, fits', count(), sum(r.v), sum(l.k)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
FULL JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k AND l.k < r.v
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 110000000, log_comment = 'spill_at_threshold_full_mixed_cond_fits';

SELECT 'full, mixed condition, spills', count(), sum(r.v), sum(l.k)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
FULL JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k AND l.k < r.v
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_full_mixed_cond_spills';

-- Ten right rows per key, so the join keeps a row list per key.
SELECT 'duplicate keys spill', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(100000)) AS l
INNER JOIN (SELECT number % 100000 AS k, number AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 10000000, log_comment = 'spill_at_threshold_duplicate_keys_spills';

-- 1000 keys in 1M right rows: a block has far fewer new keys than rows, and the join fits.
SELECT 'repeated keys fit', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT number % 1000 AS k, intDiv(number, 1000000) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 3000000, log_comment = 'spill_at_threshold_repeated_keys_fits';

SELECT 'repeated String keys fit', count(), sum(r.v)
FROM (SELECT toString(number) AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT toString(number % 1000) AS k, intDiv(number, 1000000) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 3000000, log_comment = 'spill_at_threshold_repeated_string_keys_fits';

-- Only the first block copies its 200-byte keys to the arena, though every block has 13 MB of them.
SELECT 'repeated FixedString keys fit', count(), sum(r.v)
FROM (SELECT toFixedString(toString(number), 200) AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT toFixedString(toString(number % 1000), 200) AS k, intDiv(number, 1000000) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 40000000, log_comment = 'spill_at_threshold_repeated_fixed_string_keys_fits';

-- A short first block brings every key, and each later block repeats them: it is larger than the threshold, and dropped.
SELECT 'repeated blocks fit', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(0) AS v FROM numbers(1000) UNION ALL SELECT number % 1000 AS k, toUInt64(0) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 200000, log_comment = 'spill_at_threshold_repeated_blocks_fits';

SELECT 'repeated blocks fit, grace_hash', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(0) AS v FROM numbers(1000) UNION ALL SELECT number % 1000 AS k, toUInt64(0) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 200000, log_comment = 'spill_at_threshold_repeated_blocks_grace_fits';

-- 2048 keys fill the hash table to its limit, where one more key would double it past the threshold.
SELECT 'repeated blocks fit, full table', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(2048)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(0) AS v FROM numbers(2048) UNION ALL SELECT number % 2048 AS k, toUInt64(0) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 300000, log_comment = 'spill_at_threshold_repeated_blocks_full_table_fits';

-- The first later block brings one new key, so the map keeps that block, which does not fit: the join switches after the
-- key went in. Only the rows of that key have `v = 1`.
SELECT 'repeated blocks, then a new key', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1001)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(0) AS v FROM numbers(1000) UNION ALL SELECT number % 1001 AS k, toUInt64(number % 1001 = 1000) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 200000, log_comment = 'spill_at_threshold_new_key_after_repeated_blocks';

SELECT 'repeated blocks, then a new key, grace_hash', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1001)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(0) AS v FROM numbers(1000) UNION ALL SELECT number % 1001 AS k, toUInt64(number % 1001 = 1000) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 200000, log_comment = 'spill_at_threshold_new_key_after_repeated_blocks_grace';

-- One key in every right row: a split cannot separate it, so the bucket goes over the threshold instead of
-- splitting until it runs out of buckets. `v` is 0 in every row, so `sum` does not depend on the row that
-- `ANY` and `SEMI` keep.
SELECT 'one key, any left', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1)) AS l
ANY LEFT JOIN (SELECT number % 1 AS k, intDiv(number, 10000) AS v FROM numbers(10000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 512, max_bytes_before_external_join = 45000;

SELECT 'one key, left semi', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1)) AS l
LEFT SEMI JOIN (SELECT number % 1 AS k, intDiv(number, 10000) AS v FROM numbers(10000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 512, max_bytes_before_external_join = 45000;

SELECT 'one key, grace_hash', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1)) AS l
INNER JOIN (SELECT number % 1 AS k, number AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 3000000;

-- NULL keys after one key, and one key after NULL keys: the kept NULL rows have a hash of their own, so a split takes
-- them off the key.
SELECT 'one key, then NULL keys', count(), sum(r.v), countIf(l.k = 0)
FROM (SELECT toNullable(number) AS k FROM numbers(2)) AS l
RIGHT JOIN (SELECT if(number < 65409, toNullable(toUInt64(0)), NULL) AS k, number AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 3000000, log_comment = 'spill_at_threshold_one_key_then_nulls';

SELECT 'NULL keys, then one key', count(), sum(r.v), countIf(l.k = 0)
FROM (SELECT toNullable(number) AS k FROM numbers(2)) AS l
RIGHT JOIN (SELECT if(number < 65409, NULL, toNullable(toUInt64(0))) AS k, number AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 3000000, log_comment = 'spill_at_threshold_nulls_then_one_key';

-- A set map (the join reads no right row) drops the block of NULL keys, so nothing it holds has another hash than the key.
SELECT 'NULL keys, then one key, left semi', count()
FROM (SELECT toNullable(toUInt64(0)) AS k) AS l
LEFT SEMI JOIN (SELECT if(number < 65409, NULL, toNullable(toUInt64(0))) AS k FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 3000000, enable_join_key_only_hash_tables = 1,
    log_comment = 'spill_at_threshold_nulls_then_one_key_semi';

SYSTEM FLUSH LOGS query_log;

SELECT
    replaceOne(log_comment, 'spill_at_threshold_', '') AS query,
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] AS switched,
    ProfileEvents['ExternalJoinUncompressedBytes'] > 0 AS wrote_to_disk
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'spill\_at\_threshold\_%'
ORDER BY event_time_microseconds;

-- What the join holds when it switches: below the threshold, and above 0.7 of it with one build slot (the serial layout,
-- or one thread). Each concurrent build thread can lower it by a block it has in flight, so the other rows check above half.
-- The row lists of `duplicate keys spill` are counted after each insert, so it can switch above the threshold.
-- `new key after repeated blocks` switches on a block larger than the threshold, holding the 1000 keys of its first block.
SELECT
    replaceOne(log_comment, 'spill_at_threshold_', '') AS query,
    ProfileEvents['JoinSpillingHashJoinBytesAtSwitch'] < toUInt64(Settings['max_bytes_before_external_join']) AS below_threshold,
    ProfileEvents['JoinSpillingHashJoinBytesAtSwitch'] > toUInt64(Settings['max_bytes_before_external_join'])
        * if(Settings['hash_join_layout'] = 'serial' OR Settings['max_threads'] = '1', 0.7, 0.5) AS above_floor
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'spill\_at\_threshold\_%'
    AND ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0
    AND log_comment NOT IN ('spill_at_threshold_duplicate_keys_spills', 'spill_at_threshold_new_key_after_repeated_blocks')
ORDER BY event_time_microseconds;

-- A join that spills switches before it holds its whole right side (about 72 MiB), so its query peak stays below that.
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 76000000 AS switched_early
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_serial_spills';

-- The same for `grace_hash`, which splits a bucket instead of inserting a block that would take it over the threshold.
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 80000000 AS split_early
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_grace_spills';

-- The dropped blocks of repeated keys, about 1 MB each, are not kept.
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 12000000 AS blocks_dropped
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'spill\_at\_threshold\_repeated\_blocks%'
ORDER BY event_time_microseconds;

-- After several splits the peak stays near that of one bucket: a table twice the size of the one it needs takes it past 108 MB.
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 108000000 AS sized_after_split
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_grace_splits';

-- The split's table holds its 1.1M keys without growing, so the peak stays below the threshold.
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 104857600 AS sized_after_split
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_grace_splits_key_only';
