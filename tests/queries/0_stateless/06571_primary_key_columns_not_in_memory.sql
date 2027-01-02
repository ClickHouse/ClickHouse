-- The first key column changes in every mark of these parts, so they have only this column in memory
-- (`primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns`), except for the large parts that are read with `FINAL`.

SET enable_parallel_replicas = 0, use_query_condition_cache = 0, allow_suspicious_low_cardinality_types = 1;

-- A read in the order of the key does not read the parts that start after the first rows of the result.
DROP TABLE IF EXISTS t_in_order;
CREATE TABLE t_in_order
(
    p UInt8, a UInt64,
    i Int64, u UInt8, d Date, d32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC'), dec Decimal(18, 2), e Enum8('x' = -5, 'y' = 5),
    id UUID, ip4 IPv4, ip6 IPv6, fs FixedString(2), lc LowCardinality(FixedString(2)), s String
)
ENGINE = MergeTree PARTITION BY p ORDER BY (a, i, u, d, d32, dt, dt64, dec, e, id, ip4, ip6, fs, lc, s)
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;

INSERT INTO t_in_order SELECT number % 10 AS p, p * 100000 + number, -number, number, number, -number, number, -number, -number, 'x',
    toUUID('00000000-0000-0000-0000-000000000000'), toIPv4(number), toIPv6('::'), 'f', 'l', ''
FROM numbers(100000);

-- Columns that are not in memory are read as default values.
SELECT 'only the first column is in memory', max(a) != 0, max(dt) = 0 FROM mergeTreeIndex(currentDatabase(), t_in_order);

SET optimize_read_in_order = 1, read_in_order_use_virtual_row = 1;

SELECT a, i FROM t_in_order ORDER BY a, i, u, d, d32, dt, dt64, dec, e, id, ip4, ip6, fs, lc, s LIMIT 1 SETTINGS log_comment = 'asc, 1 part';
SELECT a, i FROM t_in_order ORDER BY a, i, u, d, d32, dt, dt64, dec, e, id, ip4, ip6, fs, lc, s LIMIT 1
SETTINGS log_comment = 'asc, all parts', read_in_order_use_virtual_row = 0;
SELECT a, i FROM t_in_order ORDER BY a DESC, i DESC, u DESC, d DESC, d32 DESC, dt DESC, dt64 DESC, dec DESC, e DESC, id DESC, ip4 DESC, ip6 DESC, fs DESC, lc DESC
LIMIT 1 SETTINGS log_comment = 'desc, 1 part';
SELECT a, i FROM t_in_order ORDER BY a DESC, i DESC, u DESC, d DESC, d32 DESC, dt DESC, dt64 DESC, dec DESC, e DESC, id DESC, ip4 DESC, ip6 DESC, fs DESC, lc DESC
LIMIT 1 SETTINGS log_comment = 'desc, all parts', read_in_order_use_virtual_row = 0;

-- `String` has no greatest value, so this reads all the parts.
SELECT a, i FROM t_in_order ORDER BY a DESC, i DESC, u DESC, d DESC, d32 DESC, dt DESC, dt64 DESC, dec DESC, e DESC, id DESC, ip4 DESC, ip6 DESC, fs DESC, lc DESC, s DESC LIMIT 1;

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
