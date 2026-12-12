-- Parallel `LIMIT BY` drops rows before its scatter through a cache of the keys seen last, which holds keys
-- of every type: fixed-size keys packed into 8 or 16 bytes, after a bitmap of their NULLs; a `String` key, or
-- a `LowCardinality(String)` key read through its dictionary, by its bytes; and any other keys by their
-- serialized bytes. Under `ORDER BY`, every stream also drops rows before its sort, by the values of the first
-- sort column mapped to numbers that sort alike, and the scatter of the sorted streams counts the first rows
-- of every key. The queries return the keys and the sort values, which do not depend on the choice among
-- equal values, and they equal those of the serial `LIMIT BY`, which the reference holds.

SET allow_parallel_limit_by = 1, max_threads = 4, max_block_size = 1024;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;

-- Keys: a bitmap of NULLs in 8 and in 16 bytes; a `LowCardinality(String)` whose dictionary is indexed by one
-- and by two bytes; serialized keys.
SELECT 'Nullable(UInt32)', count(), sum(cityHash64(ifNull(k, 0), isNull(k))) FROM (SELECT if(number % 7 = 0, NULL, number % 100)::Nullable(UInt32) AS k FROM numbers_mt(20000) LIMIT 2 OFFSET 1 BY k)
SETTINGS log_comment = '06063_parallel_limit_by_key_and_sort_types/nullable';
SELECT 'Nullable(UInt64)', count(), sum(cityHash64(ifNull(k, 0), isNull(k))) FROM (SELECT if(number % 7 = 0, NULL, number % 100)::Nullable(UInt64) AS k FROM numbers_mt(20000) LIMIT 2 OFFSET 1 BY k);
SELECT 'LowCardinality(String)', count(), sum(cityHash64(k)) FROM (SELECT toLowCardinality(toString(number % 100)) AS k FROM numbers_mt(20000) LIMIT 2 OFFSET 1 BY k)
SETTINGS log_comment = '06063_parallel_limit_by_key_and_sort_types/low_cardinality';
SELECT 'LowCardinality(String), two-byte indexes', count(), sum(cityHash64(k)) FROM (SELECT toLowCardinality(toString(number % 1000)) AS k FROM numbers_mt(20000) LIMIT 2 OFFSET 1 BY k);
SELECT 'String, UInt64', count(), sum(cityHash64(s, n)) FROM (SELECT toString(number % 10) AS s, number % 13 AS n FROM numbers_mt(20000) LIMIT 2 OFFSET 1 BY s, n)
SETTINGS log_comment = '06063_parallel_limit_by_key_and_sort_types/serialized';
-- A serialized key gives its bytes back after its lookup, so the keys of a block do not pile up, also large ones
-- that never take an entry.
CREATE TABLE limit_by_large_key (s LowCardinality(String)) ENGINE = Memory;
INSERT INTO limit_by_large_key VALUES (repeat('x', 100000));
SELECT 'large serialized key', count() FROM (SELECT s, number % 2 AS k FROM numbers_mt(100000) CROSS JOIN limit_by_large_key LIMIT 1 BY s, k)
SETTINGS max_memory_usage = '100M';
DROP TABLE limit_by_large_key;

-- A cache that drops too few rows pauses after it has filled its sets, and then it only looks up the keys of a
-- sample of them, read as the active cache reads them.
SELECT 'paused: Nullable(UInt64)', count(), sum(cityHash64(ifNull(k, 0), isNull(k))) FROM (SELECT if(number % 100 = 0, NULL, number)::Nullable(UInt64) AS k FROM numbers_mt(300000) LIMIT 2 OFFSET 1 BY k)
SETTINGS log_comment = '06063_parallel_limit_by_key_and_sort_types/paused';

-- Sort columns: floats with NaN and negative zero, in both directions and with NaN first; integers of 16 and
-- 32 bytes, signed and unsigned; strings and fixed strings by their first bytes; NULLs first and last; and
-- `LowCardinality` columns through their dictionaries.
SELECT 'Float64', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, if(number % 11 = 0, nan, if(number % 13 = 0, -0., (cityHash64(number) % 2001)::Float64 - 999.5)) AS o FROM numbers_mt(20000) ORDER BY o LIMIT 2 OFFSET 1 BY k);
SELECT 'Float64 DESC', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, if(number % 11 = 0, nan, if(number % 13 = 0, -0., (cityHash64(number) % 2001)::Float64 - 999.5)) AS o FROM numbers_mt(20000) ORDER BY o DESC LIMIT 2 OFFSET 1 BY k);
SELECT 'Float32 NULLS FIRST', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, if(number % 11 = 0, toFloat32(nan), toFloat32(toInt32(cityHash64(number) % 1000) - 500)) AS o FROM numbers_mt(20000) ORDER BY o NULLS FIRST LIMIT 2 OFFSET 1 BY k);
SELECT 'Int128 DESC', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, toInt128(cityHash64(number) % 1000) * if(number % 2 = 0, 1, -1) * toInt128('18446744073709551616') AS o FROM numbers_mt(20000) ORDER BY o DESC LIMIT 2 OFFSET 1 BY k);
SELECT 'UInt256', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, toUInt256(cityHash64(number) % 1000) AS o FROM numbers_mt(20000) ORDER BY o LIMIT 2 OFFSET 1 BY k);
SELECT 'String', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, toString(cityHash64(number) % 100000) AS o FROM numbers_mt(20000) ORDER BY o LIMIT 2 OFFSET 1 BY k);
SELECT 'FixedString DESC', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, toFixedString(toString(cityHash64(number) % 1000), 4) AS o FROM numbers_mt(20000) ORDER BY o DESC LIMIT 2 OFFSET 1 BY k);
SELECT 'Nullable NULLS FIRST', count(), sum(cityHash64(k, ifNull(o, 0), isNull(o))) FROM (SELECT number % 100 AS k, if(number % 199 = 0, NULL, cityHash64(number) % 1000) AS o FROM numbers_mt(20000) ORDER BY o NULLS FIRST LIMIT 2 OFFSET 1 BY k);
SELECT 'Nullable DESC NULLS LAST', count(), sum(cityHash64(k, ifNull(o, 0), isNull(o))) FROM (SELECT number % 100 AS k, if(number % 199 = 0, NULL, cityHash64(number) % 1000) AS o FROM numbers_mt(20000) ORDER BY o DESC NULLS LAST LIMIT 2 OFFSET 1 BY k);
SELECT 'LowCardinality(String) order', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, toLowCardinality(toString(cityHash64(number) % 500)) AS o FROM numbers_mt(20000) ORDER BY o LIMIT 2 OFFSET 1 BY k);
SELECT 'LowCardinality(Nullable(String)) order DESC', count(), sum(cityHash64(k, ifNull(o, ''), isNull(o))) FROM (SELECT number % 100 AS k, toLowCardinality(if(number % 7 = 0, NULL, toString(cityHash64(number) % 500))) AS o FROM numbers_mt(20000) ORDER BY o DESC LIMIT 2 OFFSET 1 BY k);

-- Rows that arrive in the reverse of the sort order, and rows that tie on the first sort column, pass a
-- comparison of sort values, but the scatter of the sorted streams counts the first rows of every key.
SELECT 'reverse arrival', count(), sum(cityHash64(k, ts)) FROM (SELECT number % 2 AS k, number AS ts FROM numbers_mt(20000) ORDER BY ts DESC LIMIT 2 OFFSET 1 BY k)
SETTINGS log_comment = '06063_parallel_limit_by_key_and_sort_types/reverse';
SELECT 'ties on the first sort column', count(), sum(cityHash64(k, o)) FROM (SELECT number % 2 AS k, intDiv(number, 100000) AS c, cityHash64(number) AS o FROM numbers_mt(20000) ORDER BY c, o LIMIT 2 OFFSET 1 BY k);

SYSTEM FLUSH LOGS query_log;
SELECT 'the cache drops rows of Nullable, LowCardinality and serialized keys', count(), min(ProfileEvents['RecentKeysFilterDroppedRows']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
    AND log_comment IN ('06063_parallel_limit_by_key_and_sort_types/nullable', '06063_parallel_limit_by_key_and_sort_types/low_cardinality', '06063_parallel_limit_by_key_and_sort_types/serialized');
SELECT 'the cache pauses on unique keys', count(), min(ProfileEvents['RecentKeysFilterPaused']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment = '06063_parallel_limit_by_key_and_sort_types/paused';
SELECT 'the scatter counts the rows of the sorted streams', ProfileEvents['RecentKeysFilterDroppedRows'] > 15000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment = '06063_parallel_limit_by_key_and_sort_types/reverse';

-- Every stream is sorted before the scatter, behind the cache that compares sort values, and every partition
-- only merges its sorted pieces. A table read in the order of the `ORDER BY` needs no sort before the
-- scatter.
SELECT 'plan', countIf(explain LIKE '%RecentKeysFilterTransform%'), countIf(explain LIKE '%PartialSortingTransform%'), countIf(explain LIKE '%MergeSortingTransform%')
FROM (EXPLAIN PIPELINE SELECT k, o FROM (SELECT number % 100 AS k, cityHash64(number) AS o FROM numbers_mt(20000)) ORDER BY o LIMIT 2 OFFSET 1 BY k);
CREATE TABLE limit_by_sorted (id UInt64, k UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1024;
INSERT INTO limit_by_sorted SELECT number, number % 100 FROM numbers(20000);
-- Parallel replicas do not read in order, so the plan is checked on a local read.
SELECT 'plan of a read in order', countIf(explain LIKE '%RecentKeysFilterTransform%'), countIf(explain LIKE '%PartialSortingTransform%'), countIf(explain LIKE '%MergeSortingTransform%')
FROM (EXPLAIN PIPELINE SELECT k, id FROM limit_by_sorted ORDER BY id LIMIT 2 OFFSET 1 BY k
    SETTINGS optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0,
        merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1);
DROP TABLE limit_by_sorted;
