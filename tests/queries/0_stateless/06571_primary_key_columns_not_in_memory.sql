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
INSERT INTO t_in_order SELECT number % 10 AS p, p * 100000 + number,
    multiIf(number < 10, -9223372036854775808, number >= 99990, 9223372036854775807, -number),
    multiIf(number < 10, 0, number >= 99990, 255, 7),
    multiIf(number < 10, 0, number >= 99990, 65535, 7),
    multiIf(number < 10, 0, number >= 99990, 4294967295, 7),
    if(number < 10, 'x', 'y'),
    toUUID(if(number < 10, '00000000-0000-0000-0000-000000000000', 'ffffffff-ffff-ffff-ffff-ffffffffffff')),
    toIPv4(if(number < 10, '0.0.0.0', '255.255.255.255')),
    toIPv6(if(number < 10, '::', 'ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff')),
    unhex(if(number < 10, '0000', 'FFFF')), unhex(if(number < 10, '0000', 'FFFF')),
    multiIf(number < 10, toDate32('1900-01-01'), number >= 99990, toDate32('2299-12-31'), toDate32('2000-01-01')),
    multiIf(number < 10, toDateTime64('1900-01-01 00:00:00', 3, 'UTC'), number >= 99990, toDateTime64('2299-12-31 23:59:59.999', 3, 'UTC'), toDateTime64(7, 3, 'UTC')),
    multiIf(number < 10, toDecimal64('-9999999999999999.99', 2), number >= 99990, toDecimal64('9999999999999999.99', 2), toDecimal64(7, 2)),
    ''
FROM numbers(100000);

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

-- `FINAL` splits the rows with one `a` by `b`, although the small part does not have `b` in memory.
SET max_threads = 4, max_final_threads = 4, max_threads_min_free_memory_per_thread = 0, make_distributed_plan = 0,
    split_intersecting_parts_ranges_into_layers_final = 1, split_parts_ranges_into_intersecting_and_non_intersecting_final = 1;

DROP TABLE IF EXISTS t_final;
CREATE TABLE t_final (a UInt64, b UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
SYSTEM STOP MERGES t_final;
INSERT INTO t_final SELECT intDiv(number, 10000), number % 10000, 1 FROM numbers(100000);
-- The rows with one `a` are in two granules.
INSERT INTO t_final SELECT intDiv(number + 50, 100), number % 100 * 100, 2 FROM numbers(3000);

SELECT 'FINAL';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final FINAL WHERE a = 5) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v) FROM t_final FINAL WHERE a = 5;
SELECT count(), sum(v) FROM t_final FINAL WHERE a = 5 SETTINGS max_final_threads = 1;
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final FINAL;
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final FINAL SETTINGS max_final_threads = 1;

-- The parts without `b` have most of the granules, so `FINAL` splits only by `a`.
INSERT INTO t_final SELECT intDiv(number, 100), number % 100 * 100, 3 FROM numbers(100000);

SELECT 'FINAL, a large part without the column';
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final FINAL;
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final FINAL SETTINGS max_final_threads = 1;

DROP TABLE t_final;

-- The same in the reverse order of the key, and the small part is read by several ranges of marks.
DROP TABLE IF EXISTS t_final_reverse;
CREATE TABLE t_final_reverse (a UInt64, b UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (a DESC, b DESC)
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', use_primary_key_cache = 0, allow_experimental_reverse_key = 1,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
SYSTEM STOP MERGES t_final_reverse;
INSERT INTO t_final_reverse SELECT intDiv(number, 10000), number % 10000, 1 FROM numbers(100000);
INSERT INTO t_final_reverse SELECT intDiv(number + 50, 100), number % 100 * 100, 2 FROM numbers(3000);

SELECT 'FINAL, reverse key';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final_reverse FINAL WHERE a IN (2, 5, 8)) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_reverse FINAL WHERE a IN (2, 5, 8);
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_reverse FINAL WHERE a IN (2, 5, 8) SETTINGS max_final_threads = 1;

DROP TABLE t_final_reverse;

-- Every layer would read the granules with `a = 5` of all the small parts, so `FINAL` splits only by `a`, which has one value here.
DROP TABLE IF EXISTS t_final_many_parts;
CREATE TABLE t_final_many_parts (p UInt8, a UInt64, b UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) PARTITION BY p ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
INSERT INTO t_final_many_parts SELECT 0, 5, number, 1 FROM numbers(10000);
INSERT INTO t_final_many_parts SELECT number % 10 + 1 AS p, intDiv(number, 1000), number % 1000 * 7, 2 FROM numbers(30000);

SELECT 'FINAL, many small parts';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final_many_parts FINAL WHERE a = 5) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_many_parts FINAL WHERE a = 5;
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_many_parts FINAL WHERE a = 5 SETTINGS max_final_threads = 1;

DROP TABLE t_final_many_parts;

-- A granule of the small part has much more rows than a granule of the large part. Every layer would read the same rows of the small part,
-- which is few granules but many rows, so `FINAL` splits only by `a`.
DROP TABLE IF EXISTS t_final_granules;
CREATE TABLE t_final_granules (a UInt64, b UInt64, v UInt64, s String) ENGINE = ReplacingMergeTree(v) ORDER BY (a, b)
SETTINGS index_granularity = 1000, index_granularity_bytes = 4096, use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
SYSTEM STOP MERGES t_final_granules;
INSERT INTO t_final_granules SELECT 5, number, 1, repeat('x', 2000) FROM numbers(2000);
INSERT INTO t_final_granules SELECT intDiv(number, 120), number % 120 * 7, 2, '' FROM numbers(3000);

SELECT 'FINAL, large granules in the small part';
SELECT count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final_granules FINAL WHERE a = 5) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_granules FINAL WHERE a = 5;
SELECT count(), sum(v), sum(cityHash64(a, b, v)) FROM t_final_granules FINAL WHERE a = 5 SETTINGS max_final_threads = 1;

DROP TABLE t_final_granules;
