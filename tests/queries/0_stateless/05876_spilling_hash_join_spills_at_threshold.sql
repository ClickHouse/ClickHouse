-- Tags: long
-- Random settings limits: max_block_size=(65409, 65409); grace_hash_join_initial_buckets=(1, 1); query_plan_optimize_join_order_randomize=(0, 0); query_plan_read_in_order_through_join=(0, 0); enable_join_runtime_filters=(0, 0)

-- A hash join that fits in `max_bytes_before_external_join` stays in memory, and one that does not switches to
-- `grace_hash` before it goes over. The right side (1M unique keys, one payload column) needs about 50 MB, so it
-- fits in 110 MB and not in 30 MB. The queries return `count()`, most also `sum()` of a right column: a right block
-- lost or inserted twice while the join switches changes them.

SET join_algorithm = 'hash';
SET max_bytes_ratio_before_external_join = 0;
SET collect_hash_table_stats_during_joins = 0;
SET query_plan_join_swap_table = 'false';
-- A join with `max_rows_in_join` or `max_bytes_in_join` stores every row, and the test profile sets both.
SET max_rows_in_join = 0, max_bytes_in_join = 0;

SELECT 'serial fits', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'serial', max_threads = 4, max_bytes_before_external_join = 110000000, log_comment = 'spill_at_threshold_serial_fits';

SELECT 'serial spills', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'serial', max_threads = 4, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_serial_spills';

-- 20% above what the right side needs: the join switches only at its threshold, so it stays in memory.
SELECT 'serial fits near the threshold', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'serial', max_threads = 4, max_bytes_before_external_join = 60000000, log_comment = 'spill_at_threshold_serial_fits_near';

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

-- One build thread: one slot holds every bucket of the parallel layout.
SELECT 'parallel fits, 1 thread', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 1, max_bytes_before_external_join = 110000000, log_comment = 'spill_at_threshold_parallel1_fits';

SELECT 'parallel spills, 1 thread', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 1, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_parallel1_spills';

-- `grace_hash` splits its bucket only when the bucket would not fit: at 110 MB nothing is written to disk.
SELECT 'grace_hash fits', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 4, max_bytes_before_external_join = 110000000, log_comment = 'spill_at_threshold_grace_fits';

SELECT 'grace_hash spills', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 4, max_bytes_before_external_join = 30000000, log_comment = 'spill_at_threshold_grace_spills';

-- 20% above what the bucket needs, so nothing is written to disk.
SELECT 'grace_hash fits near the threshold', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 4, max_bytes_before_external_join = 60000000, log_comment = 'spill_at_threshold_grace_fits_near';

-- Four times the rows: the bucket splits several times.
SELECT 'grace_hash splits several times', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(4000000)) AS l
INNER JOIN (SELECT number AS k, number * 3 AS v FROM numbers(4000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 2, max_bytes_before_external_join = 60000000, log_comment = 'spill_at_threshold_grace_splits';

-- No payload column: a table of the 2.2M keys does not fit. After one split each bucket keeps 1.1M keys,
-- and a table of those fits.
SELECT 'grace_hash splits, key only', count(), sum(l.k)
FROM (SELECT number AS k FROM numbers(2200000)) AS l
INNER JOIN (SELECT number AS k FROM numbers(2200000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 60000000, log_comment = 'spill_at_threshold_grace_splits_key_only';

-- One bucket at most, so the bucket cannot split: it goes over the threshold, and nothing is written to disk.
SELECT 'grace_hash at the bucket limit', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(600000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers(600000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_max_buckets = 1, max_threads = 1, max_bytes_before_external_join = 30000000,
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

-- Two `Nullable` keys: the join keeps their merged null map for the right rows with a NULL key, 1 MB of the 5 MB the right
-- side needs. `max_rows_in_join` makes the join insert the blocks in early rounds, after which more blocks come.
SELECT 'full, two Nullable keys, spills', count()
FROM (SELECT toNullable(toUInt8(number % 256)) AS a, toNullable(toUInt8(number % 251)) AS b FROM numbers(1000)) AS l
FULL JOIN (SELECT if(number % 1000 != 0, NULL, toUInt8(number % 256)) AS a, toNullable(toUInt8(number % 251)) AS b FROM numbers(1000000)) AS r
USING (a, b)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 16384, max_rows_in_join = 100000,
    max_bytes_before_external_join = 4500000, log_comment = 'spill_at_threshold_full_nullable_keys_spills';

-- Ten right rows per key, so the join keeps a row list per key.
SELECT 'duplicate keys spill', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(100000)) AS l
INNER JOIN (SELECT number % 100000 AS k, number AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 10000000, log_comment = 'spill_at_threshold_duplicate_keys_spills';

-- 1000 keys in 1M right rows: a block has far fewer new keys than rows, and the join fits.
SELECT 'repeated keys fit', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT number % 1000 AS k, intDiv(number, 1000000) AS v FROM numbers(1000000, 1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 3000000, log_comment = 'spill_at_threshold_repeated_keys_fits';

SELECT 'repeated String keys fit', count(), sum(r.v)
FROM (SELECT toString(number) AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT toString(number % 1000) AS k, intDiv(number, 1000000) AS v FROM numbers(1000000, 1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 3000000, log_comment = 'spill_at_threshold_repeated_string_keys_fits';

-- 200-byte keys, 13 MB of them in every block: only the 1000 keys of the first block go to the arena, so the join fits.
SELECT 'repeated FixedString keys fit', count(), sum(r.v)
FROM (SELECT toFixedString(toString(number), 200) AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT toFixedString(toString(number % 1000), 200) AS k, intDiv(number, 1000000) AS v FROM numbers(1000000, 1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 40000000, log_comment = 'spill_at_threshold_repeated_fixed_string_keys_fits';

-- A short first block brings every key. Each later block repeats them and is larger than the threshold: the join drops it.
SELECT 'repeated blocks fit', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(1) AS v FROM numbers(1000) UNION ALL SELECT number % 1000 AS k, toUInt64(1) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 200000, log_comment = 'spill_at_threshold_repeated_blocks_fits';

SELECT 'repeated blocks fit, grace_hash', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(1) AS v FROM numbers(1000) UNION ALL SELECT number % 1000 AS k, toUInt64(1) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 200000, log_comment = 'spill_at_threshold_repeated_blocks_grace_fits';

-- The same with the parallel layout. With one thread the join fits; with four it may switch.
SELECT 'repeated blocks fit, parallel, 1 thread', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(1) AS v FROM numbers(1000) UNION ALL SELECT number % 1000 AS k, toUInt64(1) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'parallel', max_threads = 1, max_bytes_before_external_join = 1500000, log_comment = 'spill_at_threshold_repeated_blocks_parallel1_fits';

SELECT 'repeated blocks, parallel', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(1) AS v FROM numbers(1000) UNION ALL SELECT number % 1000 AS k, toUInt64(1) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'parallel', max_threads = 4, max_bytes_before_external_join = 3000000;

-- The first later block brings one new key, so the join must keep that block. The block does not fit, and the join
-- spills. Only the rows of that key have `v = 1`.
SELECT 'repeated blocks, then a new key', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1001)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(0) AS v FROM numbers(1000) UNION ALL SELECT number % 1001 AS k, toUInt64(number % 1001 = 1000) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_bytes_before_external_join = 200000, log_comment = 'spill_at_threshold_new_key_after_repeated_blocks';

SELECT 'repeated blocks, then a new key, grace_hash', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1001)) AS l
ANY LEFT JOIN (SELECT number AS k, toUInt64(0) AS v FROM numbers(1000) UNION ALL SELECT number % 1001 AS k, toUInt64(number % 1001 = 1000) AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 200000, log_comment = 'spill_at_threshold_new_key_after_repeated_blocks_grace';

-- One key in every right row. The hash join drops each block after the first, whose key it has. `v` is 1 in every
-- row, so `sum` does not depend on the row that `ANY` keeps.
SELECT 'one key, any left', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1)) AS l
ANY LEFT JOIN (SELECT number % 1 AS k, intDiv(number, 10000) AS v FROM numbers(10000, 10000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 512, max_bytes_before_external_join = 45000;

-- A split cannot separate the one key, so the `grace_hash` bucket goes over the threshold instead of splitting
-- until it runs out of buckets.
SELECT 'one key, grace_hash', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1)) AS l
INNER JOIN (SELECT number % 1 AS k, number AS v FROM numbers(1000000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 3000000;

-- The empty table of `UInt16` keys is larger than the threshold, so no split can fit a bucket under it, and a split of these
-- rows frees less memory than the write buffers of its files take: the bucket keeps its rows and writes nothing to disk.
SELECT 'UInt16 keys, grace_hash', count(), sum(r.v)
FROM (SELECT toUInt16(number) AS k FROM numbers(10)) AS l
INNER JOIN (SELECT toUInt16(number % 10000) AS k, number AS v FROM numbers(100000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', hash_join_layout = 'serial', max_threads = 1, max_block_size = 8192,
    max_bytes_before_external_join = 100000, max_memory_usage = 64000000, log_comment = 'spill_at_threshold_uint16_keys_grace';

SELECT 'UInt16 keys, legacy grace_hash', count(), sum(r.v)
FROM (SELECT toUInt16(number) AS k FROM numbers(10)) AS l
INNER JOIN (SELECT toUInt16(number % 10000) AS k, number AS v FROM numbers(100000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', hash_join_layout = 'serial', max_threads = 1, max_block_size = 8192,
    max_bytes_before_external_join = 0, legacy_join_size_limits_trigger_spilling = 1, max_bytes_in_join = 100000,
    max_memory_usage = 64000000, log_comment = 'spill_at_threshold_uint16_keys_legacy_grace';

SELECT 'UInt16 keys, hash', count(), sum(r.v)
FROM (SELECT toUInt16(number) AS k FROM numbers(10)) AS l
INNER JOIN (SELECT toUInt16(number % 10000) AS k, number AS v FROM numbers(100000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 8192, max_bytes_before_external_join = 100000,
    max_memory_usage = 64000000, log_comment = 'spill_at_threshold_uint16_keys_hash';

-- A `RIGHT JOIN` also counts the used flags of the cells: the table alone is below the threshold, with its flags it is not.
SELECT 'UInt16 keys, right join, grace_hash', count(), sum(r.v), countIf(l.k = 0)
FROM (SELECT toUInt16(number) AS k FROM numbers(10)) AS l
RIGHT JOIN (SELECT toUInt16(number % 10000) AS k, number AS v FROM numbers(100000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', hash_join_layout = 'serial', max_threads = 1, max_block_size = 8192,
    max_bytes_before_external_join = 1100000, max_memory_usage = 64000000, log_comment = 'spill_at_threshold_uint16_keys_right';

-- With long rows a split frees more memory than the write buffers of its files take, so the bucket splits while it does,
-- and the join finishes under `max_memory_usage`.
SELECT 'UInt16 keys, long rows, grace_hash', count(), sum(r.v), sum(length(r.s))
FROM (SELECT toUInt16(number) AS k FROM numbers(100)) AS l
INNER JOIN (SELECT toUInt16(number % 60000) AS k, number AS v, repeat('x', 100) AS s FROM numbers(1000000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', hash_join_layout = 'serial', max_threads = 1, max_block_size = 8192,
    max_bytes_before_external_join = 500000, max_memory_usage = 100000000, log_comment = 'spill_at_threshold_uint16_keys_long_rows';

-- NULL keys after one key, and one key after NULL keys. `RIGHT JOIN` keeps the NULL rows, and they hash apart from the
-- key, so the bucket splits and writes rows to disk.
SELECT 'one key, then NULL keys', count(), sum(r.v), countIf(l.k = 0)
FROM (SELECT toNullable(number) AS k FROM numbers(2)) AS l
RIGHT JOIN (SELECT if(number < 65409, toNullable(toUInt64(0)), NULL) AS k, number AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 3000000, log_comment = 'spill_at_threshold_one_key_then_nulls';

SELECT 'NULL keys, then one key', count(), sum(r.v), countIf(l.k = 0)
FROM (SELECT toNullable(number) AS k FROM numbers(2)) AS l
RIGHT JOIN (SELECT if(number < 65409, NULL, toNullable(toUInt64(0))) AS k, number AS v FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 3000000, log_comment = 'spill_at_threshold_nulls_then_one_key';

-- A set map (the join reads no right row) drops the block of NULL keys, so every row it holds has the key's hash.
SELECT 'NULL keys, then one key, left semi', count()
FROM (SELECT toNullable(toUInt64(0)) AS k) AS l
LEFT SEMI JOIN (SELECT if(number < 65409, NULL, toNullable(toUInt64(0))) AS k FROM numbers(1000000)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_threads = 1, max_bytes_before_external_join = 3000000, enable_join_key_only_hash_tables = 1,
    log_comment = 'spill_at_threshold_nulls_then_one_key_semi';

-- 1M short `String` keys in one block take less memory than their 16-byte keys, so the block keeps the key column and the
-- keys built ahead are not kept.
SELECT 'short String keys', count()
FROM (SELECT toString(toUInt64(0)) AS k) AS l
LEFT SEMI JOIN (SELECT toString(number % 100) AS k FROM numbers(1000000)) AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 1000000, max_bytes_before_external_join = 1000000000,
    log_comment = 'spill_at_threshold_short_string_keys';

-- `LowCardinality` keys in a bucket that splits: the join finishes under `max_memory_usage`.
SELECT 'LowCardinality keys spill', count(), sum(l.v), sum(r.v)
FROM (SELECT toLowCardinality(concat(toString(number % 3101), repeat('x', 20))) AS k, number % 3101 AS v FROM numbers(5000)) AS l
INNER JOIN (SELECT toLowCardinality(concat(toString(number % 3101), repeat('x', 20))) AS k, number % 3101 AS v FROM numbers(80000)) AS r
    ON l.k = r.k
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 4096, max_bytes_before_external_join = 1500000,
    max_memory_usage = 500000000;

SYSTEM FLUSH LOGS query_log;

SELECT
    replaceOne(log_comment, 'spill_at_threshold_', '') AS query,
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] AS switched,
    ProfileEvents['ExternalJoinUncompressedBytes'] > 0 AS wrote_to_disk
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'spill\_at\_threshold\_%'
ORDER BY event_time_microseconds;

-- What a join holds when it switches is below its threshold, unless its empty table is not (`UInt16` keys).
SELECT
    replaceOne(log_comment, 'spill_at_threshold_', '') AS query,
    ProfileEvents['JoinSpillingHashJoinBytesAtSwitch'] < toUInt64(Settings['max_bytes_before_external_join']) AS below_threshold
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'spill\_at\_threshold\_%'
    AND ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0
ORDER BY event_time_microseconds;

-- A join that spills switches before it holds its whole right side, so its query peak stays well below that of the same join
-- when it fits.
WITH (SELECT memory_usage FROM system.query_log
      WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_serial_fits') AS fits_peak
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 0.85 * fits_peak AS switched_early
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_serial_spills';

-- The same for `grace_hash`, which splits a bucket instead of inserting a block that would take it over the threshold.
WITH (SELECT memory_usage FROM system.query_log
      WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_grace_fits') AS fits_peak
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 0.85 * fits_peak AS split_early
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_grace_spills';

-- The blocks of repeated keys, 16 of about 1 MB, are dropped, so the peak stays below 12 MB.
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 12000000 AS blocks_dropped
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'spill\_at\_threshold\_repeated\_blocks%'
ORDER BY event_time_microseconds;

-- Each split leaves the bucket a table sized for the rows it keeps: a table twice that size takes the peak past 108 MB.
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 108000000 AS sized_after_split
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_grace_splits';

-- The split's table holds its 1.1M keys without growing: a table that grew would take the peak to about 100 MB.
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 80000000 AS sized_after_split
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_grace_splits_key_only';

-- 16-byte keys built ahead for each of the 1M rows would take the peak from about 23 MB to about 39 MB.
SELECT replaceOne(log_comment, 'spill_at_threshold_', '') AS query, memory_usage < 30000000 AS keys_not_built_ahead
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'spill_at_threshold_short_string_keys';
