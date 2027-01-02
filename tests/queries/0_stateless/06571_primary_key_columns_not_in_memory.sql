-- The first key column changes in every mark of these parts, so they have only this column in memory
-- (`primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns`), except for the large parts that are read with `FINAL`.

SET enable_parallel_replicas = 0, use_query_condition_cache = 0, allow_suspicious_low_cardinality_types = 1;

-- A read in the order of the key does not read the parts that start after the first rows of the result.
DROP TABLE IF EXISTS t_in_order;
CREATE TABLE t_in_order
(
    p UInt8, a UInt64,
    i Int64, u UInt8, d Date, dt DateTime('UTC'), e Enum8('x' = -128, 'y' = 127), id UUID, ip4 IPv4, ip6 IPv6,
    fs FixedString(2), lc LowCardinality(FixedString(2)), d32 Date32, dt64 DateTime64(3, 'UTC'), dec Decimal(18, 2), s String
)
ENGINE = MergeTree PARTITION BY p ORDER BY (a, i, u, d, dt, e, id, ip4, ip6, fs, lc, d32, dt64, dec, s)
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;

-- The first row of a part has the least values and the last row has the greatest ones, so a wrong bound is not before such a row in the order of the read.
INSERT INTO t_in_order SELECT number % 5 AS p, p * 100000 + number,
    multiIf(number < 10, -9223372036854775808, number >= 9990, 9223372036854775807, -number),
    multiIf(number < 10, 0, number >= 9990, 255, 7),
    multiIf(number < 10, 0, number >= 9990, 65535, 7),
    multiIf(number < 10, 0, number >= 9990, 4294967295, 7),
    if(number < 10, 'x', 'y'),
    toUUID(if(number < 10, '00000000-0000-0000-0000-000000000000', 'ffffffff-ffff-ffff-ffff-ffffffffffff')),
    toIPv4(if(number < 10, '0.0.0.0', '255.255.255.255')),
    toIPv6(if(number < 10, '::', 'ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff')),
    unhex(if(number < 10, '0000', 'FFFF')), unhex(if(number < 10, '0000', 'FFFF')),
    multiIf(number < 10, toDate32('1900-01-01'), number >= 9990, toDate32('2299-12-31'), toDate32('2000-01-01')),
    multiIf(number < 10, toDateTime64('1900-01-01 00:00:00', 3, 'UTC'), number >= 9990, toDateTime64('2299-12-31 23:59:59.999', 3, 'UTC'), toDateTime64(7, 3, 'UTC')),
    multiIf(number < 10, toDecimal64('-9999999999999999.99', 2), number >= 9990, toDecimal64('9999999999999999.99', 2), toDecimal64(7, 2)),
    ''
FROM numbers(10000);

-- Columns that are not in memory are read as default values.
SELECT 'only the first column is in memory', max(a) != 0, max(dt) = 0 FROM mergeTreeIndex(currentDatabase(), t_in_order);

SET optimize_read_in_order = 1, read_in_order_use_virtual_row = 1;

SELECT a, i FROM t_in_order ORDER BY a, i, u, d, dt, e, id, ip4, ip6, fs, lc, d32, dt64, dec, s LIMIT 1 SETTINGS log_comment = 'asc, 1 part';
SELECT a, i FROM t_in_order ORDER BY a, i, u, d, dt, e, id, ip4, ip6, fs, lc, d32, dt64, dec, s LIMIT 1
SETTINGS log_comment = 'asc, all parts', read_in_order_use_virtual_row = 0;
SELECT a, i FROM t_in_order ORDER BY a DESC, i DESC, u DESC, d DESC, dt DESC, e DESC, id DESC, ip4 DESC, ip6 DESC, fs DESC, lc DESC, d32 DESC, dt64 DESC, dec DESC
LIMIT 1 SETTINGS log_comment = 'desc, 1 part';
SELECT a, i FROM t_in_order ORDER BY a DESC, i DESC, u DESC, d DESC, dt DESC, e DESC, id DESC, ip4 DESC, ip6 DESC, fs DESC, lc DESC, d32 DESC, dt64 DESC, dec DESC
LIMIT 1 SETTINGS log_comment = 'desc, all parts', read_in_order_use_virtual_row = 0;

-- `String` has no greatest value, so this reads all the parts.
SELECT a, i FROM t_in_order ORDER BY a DESC, i DESC, u DESC, d DESC, dt DESC, e DESC, id DESC, ip4 DESC, ip6 DESC, fs DESC, lc DESC, d32 DESC, dt64 DESC, dec DESC, s DESC LIMIT 1;

SYSTEM FLUSH LOGS query_log;
SELECT 'fewer rows are read', anyIf(read_rows, log_comment = 'asc, 1 part') < anyIf(read_rows, log_comment = 'asc, all parts'),
    anyIf(read_rows, log_comment = 'desc, 1 part') < anyIf(read_rows, log_comment = 'desc, all parts')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('asc, 1 part', 'asc, all parts', 'desc, 1 part', 'desc, all parts');

DROP TABLE t_in_order;

-- All the parts start with the same `a`, so the order of the first rows depends on the missing column.
DROP TABLE IF EXISTS t_same_start;
CREATE TABLE t_same_start (p UInt8, a UInt64, b Int64, c Int32) ENGINE = MergeTree PARTITION BY p ORDER BY (a, b, c DESC)
SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', use_primary_key_cache = 0, allow_experimental_reverse_key = 1,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
INSERT INTO t_same_start SELECT number % 5 AS p, intDiv(number, 50), if(number % 10 = 7, -2147483648, 2 - p), number % 50 - 25 FROM numbers(1000);

SELECT 'same start';
SELECT countIf(match(explain, '^ *VirtualRowTransform')) > 0 FROM (EXPLAIN PIPELINE SELECT a, b, c FROM t_same_start ORDER BY a, b, c DESC LIMIT 7);
SELECT countIf(match(explain, '^ *VirtualRowTransform')) > 0 FROM (EXPLAIN PIPELINE SELECT a, b, c FROM t_same_start ORDER BY a DESC, b DESC, c LIMIT 7);
SELECT countIf(match(explain, '^ *VirtualRowTransform')) > 0 FROM (EXPLAIN PIPELINE SELECT a, -b FROM t_same_start ORDER BY a, -b DESC LIMIT 7);
SELECT a, b, c FROM t_same_start ORDER BY a, b, c DESC LIMIT 7;
SELECT a, b, c FROM t_same_start ORDER BY a DESC, b DESC, c LIMIT 7;
SELECT a, b, c FROM t_same_start ORDER BY a, b, c DESC LIMIT 7 SETTINGS optimize_read_in_order = 0;
SELECT a, b, c FROM t_same_start ORDER BY a DESC, b DESC, c LIMIT 7 SETTINGS optimize_read_in_order = 0;
-- The least value of `b` does not give a bound of an expression of `b`: `negate` overflows.
SELECT a, -b FROM t_same_start ORDER BY a, -b DESC LIMIT 7;

DROP TABLE t_same_start;

DROP TABLE IF EXISTS t_same_start_bytes;
CREATE TABLE t_same_start_bytes (p UInt8, a UInt64, f LowCardinality(FixedString(1))) ENGINE = MergeTree PARTITION BY p ORDER BY (a, f)
SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
INSERT INTO t_same_start_bytes SELECT number % 5 AS p, intDiv(number, 50), char([128, 255, 0, 64, 192][p + 1]) FROM numbers(1000);

SELECT 'same start, bytes';
SELECT countIf(match(explain, '^ *VirtualRowTransform')) > 0 FROM (EXPLAIN PIPELINE SELECT a, f FROM t_same_start_bytes ORDER BY a, f LIMIT 11);
SELECT a, hex(f), count() FROM (SELECT a, f FROM t_same_start_bytes ORDER BY a, f LIMIT 11) GROUP BY ALL ORDER BY ALL;
SELECT a, hex(f), count() FROM (SELECT a, f FROM t_same_start_bytes ORDER BY a DESC, f DESC LIMIT 11) GROUP BY ALL ORDER BY ALL;

DROP TABLE t_same_start_bytes;

-- `FINAL` splits the rows with one `a` by `b`, although the small part does not have `b` in memory.
-- A granule that is read again counts as 8192 rows, and at most a quarter of the rows can be read again, so 3 layers need at least 131072 rows.
SET max_threads = 3, max_final_threads = 3, max_threads_min_free_memory_per_thread = 0, make_distributed_plan = 0,
    split_intersecting_parts_ranges_into_layers_final = 1, split_parts_ranges_into_intersecting_and_non_intersecting_final = 1;

DROP TABLE IF EXISTS t_final;
CREATE TABLE t_final (a UInt64, b UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (a, b)
SETTINGS index_granularity = 500, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
SYSTEM STOP MERGES t_final;
INSERT INTO t_final SELECT multiIf(number < 5000, 0, number < 155000, 2, 3), number, 1 FROM numbers(160000) SETTINGS max_insert_threads = 1, max_block_size = 160000, min_insert_block_size_rows = 160000, min_insert_block_size_bytes = 0;
-- The rows with one `a` are in two granules.
INSERT INTO t_final SELECT intDiv(number + 250, 500), number % 500 * 320, 2 FROM numbers(6000);

SELECT 'FINAL';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final FINAL WHERE a = 2) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v) FROM t_final FINAL WHERE a = 2;
SELECT count(), sum(v) FROM t_final FINAL WHERE a = 2 SETTINGS max_final_threads = 1;
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final FINAL;
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final FINAL SETTINGS max_final_threads = 1;

-- The parts without `b` have many of the rows, so `FINAL` splits only by `a`.
INSERT INTO t_final SELECT intDiv(number, 500), number % 500 * 320, 3 FROM numbers(80000);

SELECT 'FINAL, a large part without the column';
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final FINAL;
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final FINAL SETTINGS max_final_threads = 1;

DROP TABLE t_final;

-- The same in the reverse order of the key, and the small part is read by several ranges of marks.
DROP TABLE IF EXISTS t_final_reverse;
CREATE TABLE t_final_reverse (a UInt64, b UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (a DESC, b DESC)
SETTINGS index_granularity = 500, index_granularity_bytes = '10Mi', use_primary_key_cache = 0, allow_experimental_reverse_key = 1,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
SYSTEM STOP MERGES t_final_reverse;
INSERT INTO t_final_reverse SELECT multiIf(number < 75000, 0, number < 80000, 1, 2), number, 1 FROM numbers(155000) SETTINGS max_insert_threads = 1, max_block_size = 155000, min_insert_block_size_rows = 155000, min_insert_block_size_bytes = 0;
INSERT INTO t_final_reverse SELECT intDiv(number + 250, 500), number % 500 * 320, 2 FROM numbers(6000);

SELECT 'FINAL, reverse key';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final_reverse FINAL WHERE a IN (0, 2)) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_reverse FINAL WHERE a IN (0, 2);
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_reverse FINAL WHERE a IN (0, 2) SETTINGS max_final_threads = 1;

DROP TABLE t_final_reverse;

-- Every layer would read the granules with `a = 5` of all the small parts, so `FINAL` splits only by `a`, which has one value here.
DROP TABLE IF EXISTS t_final_many_parts;
CREATE TABLE t_final_many_parts (p UInt8, a UInt64, b UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) PARTITION BY p ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
INSERT INTO t_final_many_parts SELECT 0, 5, number, 1 FROM numbers(10000);
INSERT INTO t_final_many_parts SELECT number % 5 + 1 AS p, intDiv(number, 500), number % 500 * 14, 2 FROM numbers(10000);

SELECT 'FINAL, many small parts';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final_many_parts FINAL WHERE a = 5) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_many_parts FINAL WHERE a = 5;
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_many_parts FINAL WHERE a = 5 SETTINGS max_final_threads = 1;

DROP TABLE t_final_many_parts;

-- The rows of the small part are much wider in the column `s`, so it is not worth reading them in every layer.
-- Neither the size on disk nor the wide column of the large part, which is not read, hides it. Without `s`, the rows are equally wide.
DROP TABLE IF EXISTS t_final_wide;
CREATE TABLE t_final_wide (a UInt64, b UInt64, v UInt64, s String, not_read String) ENGINE = ReplacingMergeTree(v) ORDER BY (a, b)
SETTINGS index_granularity = 500, index_granularity_bytes = '10Mi', use_primary_key_cache = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
SYSTEM STOP MERGES t_final_wide;
INSERT INTO t_final_wide SELECT 1, number, 1, '', repeat('b', 100) FROM numbers(150000) SETTINGS max_insert_threads = 1, max_block_size = 150000, min_insert_block_size_rows = 150000, min_insert_block_size_bytes = 0;
INSERT INTO t_final_wide SELECT intDiv(number + 250, 500), number % 500 * 300, 2, repeat('a', 1000), '' FROM numbers(20000);

SELECT 'FINAL, wide rows in the small part';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v), sum(cityHash64(s)) FROM t_final_wide FINAL WHERE a = 1) WHERE explain LIKE '%ReplacingSorted%';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final_wide FINAL WHERE a = 1) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v), sum(cityHash64(s)) FROM t_final_wide FINAL WHERE a = 1;
SELECT count(), sum(v) FROM t_final_wide FINAL WHERE a = 1;

-- A compact part does not know the sizes of its columns.
DROP TABLE IF EXISTS t_final_wide_compact;
CREATE TABLE t_final_wide_compact (a UInt64, b UInt64, v UInt64, s String, not_read String) ENGINE = ReplacingMergeTree(v) ORDER BY (a, b)
SETTINGS index_granularity = 500, index_granularity_bytes = '10Mi', use_primary_key_cache = 0, min_bytes_for_wide_part = '1Gi', min_rows_for_wide_part = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
SYSTEM STOP MERGES t_final_wide_compact;
INSERT INTO t_final_wide_compact SELECT * FROM t_final_wide WHERE v = 1 SETTINGS max_insert_threads = 1, max_threads = 1, min_insert_block_size_rows = 150000, min_insert_block_size_bytes = 0;
INSERT INTO t_final_wide_compact SELECT * FROM t_final_wide WHERE v = 2 SETTINGS max_insert_threads = 1, max_threads = 1, min_insert_block_size_rows = 20000, min_insert_block_size_bytes = 0;

SELECT 'FINAL, wide rows in the small part, compact parts';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v), sum(cityHash64(s)) FROM t_final_wide_compact FINAL WHERE a = 1) WHERE explain LIKE '%ReplacingSorted%';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final_wide_compact FINAL WHERE a = 1) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v) FROM t_final_wide_compact FINAL WHERE a = 1;

DROP TABLE t_final_wide_compact;
DROP TABLE t_final_wide;
