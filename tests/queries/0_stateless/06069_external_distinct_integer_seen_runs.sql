-- Random settings limits: prefer_external_sort_block_bytes=(65536, None)
-- When external `DISTINCT` or `LIMIT 1 BY` spills a non-empty hash table, the integer keys of each seen run are sorted
-- together: through a bitmap when they span at most 8 values per key, otherwise as offsets from the smallest key when
-- they fit 16 or 32 bits. Each query spills and must return the result of the same query in memory.
SET max_bytes_ratio_before_external_distinct = 0, max_bytes_ratio_before_external_limit_by = 0;
SET optimize_distinct_in_order = 0;
SET max_untracked_memory = 0;
SET enable_parallel_replicas = 0;

-- 524288 keys are hashed before a 16 MiB threshold spills them, and later rows repeat them: 64-bit keys spanning more
-- than 32 bits, dense negative keys, and 32-bit keys spanning 3 values per key.
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toInt64(intHash64(number % 600000)) AS k FROM numbers(1000000)) SETTINGS max_block_size = 65536, max_bytes_before_external_distinct = 16777216;
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toInt64(number % 600000) - 500000 AS k FROM numbers(1000000)) SETTINGS max_block_size = 65536, max_bytes_before_external_distinct = 16777216;
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toUInt32(number % 600000 * 3) AS k FROM numbers(1000000)) SETTINGS max_block_size = 65536, max_bytes_before_external_distinct = 16777216;

-- 30000 keys are hashed before a 2.25 MiB threshold spills them, also at the ends of the domain.
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toInt64(-9223372036854775808) + number % 60000 AS k FROM numbers(200000)) SETTINGS max_block_size = 30000, max_bytes_before_external_distinct = 2359296;
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT bitNot(toUInt64(number % 60000)) AS k FROM numbers(200000)) SETTINGS max_block_size = 30000, max_bytes_before_external_distinct = 2359296;
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toInt32(number % 60000) - 30000 AS k FROM numbers(200000)) SETTINGS max_block_size = 30000, max_bytes_before_external_distinct = 2359296;
-- Keys spanning 8 values per key still use the bitmap; 9 values per key and sparser keys use 32-bit offsets.
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toUInt64(number % 60000) * 8 AS k FROM numbers(200000)) SETTINGS max_block_size = 30000, max_bytes_before_external_distinct = 2359296;
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toUInt64(number % 60000) * 9 AS k FROM numbers(200000)) SETTINGS max_block_size = 30000, max_bytes_before_external_distinct = 2359296;
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toInt64(number % 60000) * 1000 - 15000000 AS k FROM numbers(200000)) SETTINGS max_block_size = 30000, max_bytes_before_external_distinct = 2359296;

-- 2048 keys spanning 30705 values are hashed before a 128 KiB threshold spills them: too sparse for the bitmap, they
-- fit 16-bit offsets, also at the ends of the 64-bit domain.
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toInt32(number % 100000) * 15 - 30000 AS k FROM numbers(300000)) SETTINGS max_block_size = 1024, max_bytes_before_external_distinct = 131072;
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toInt64(-9223372036854775808) + (number % 100000) * 15 AS k FROM numbers(300000)) SETTINGS max_block_size = 1024, max_bytes_before_external_distinct = 131072;
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT bitNot(toUInt64(number % 100000) * 15) AS k FROM numbers(300000)) SETTINGS max_block_size = 1024, max_bytes_before_external_distinct = 131072;

-- 32-bit keys spilled after 1.125 MiB: sparse ones are radix-sorted as they are, dense signed ones crossing zero use the bitmap.
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toUInt32(intHash32(number % 60000)) AS k FROM numbers(200000)) SETTINGS max_block_size = 30000, max_bytes_before_external_distinct = 1179648;
SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT toInt32(toInt32(number % 60000) - 30000) AS k FROM numbers(200000)) SETTINGS max_block_size = 30000, max_bytes_before_external_distinct = 1179648;

-- `LIMIT 1 BY` keeps the first row of each key in the order of `ORDER BY`.
SELECT count(), sum(cityHash64(k, v)) FROM (SELECT toInt64(intHash32(number) % 700000) - 350000 AS k, number AS v FROM numbers(1000000) ORDER BY v LIMIT 1 BY k) SETTINGS max_block_size = 65536, max_bytes_before_external_limit_by = 16777216;

-- Every query above spilled its hash table.
SYSTEM FLUSH LOGS query_log;
SELECT count(), min(ProfileEvents['ExternalDistinctWritePart'] > 0) FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND query LIKE '%SELECT count(), sum(cityHash64(k)), min(k), max(k) FROM (SELECT DISTINCT%' AND query NOT LIKE '%system.query_log%';
SELECT count(), min(ProfileEvents['ExternalLimitByWritePart'] > 0) FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND query LIKE '%SELECT count(), sum(cityHash64(k, v)) FROM (SELECT%' AND query NOT LIKE '%system.query_log%';
