-- Primary key, partition key and skip index analysis over `mortonEncode128` and `hilbertEncode128`, whose
-- coordinates are `UInt64`, signed integers or `DateTime64`.

SET parallel_replicas_index_analysis_only_on_coordinator = 0;
SET use_primary_key = 1, analyze_index_with_space_filling_curves = 1, max_streams_for_merge_tree_reading = 1;
-- A comparison of a date with a `DateTime` converts the date in the session time zone.
SET session_timezone = 'UTC';
-- The queries check how many rows the space-filling curve analysis reads, so don't prune parts by their minmax
-- statistics first.
SET use_statistics_for_part_pruning = 0;

DROP TABLE IF EXISTS t_hilbert_128;

-- `x` is above 2^32. `t` is around 1970, where its coordinate, which has the sign bit flipped, crosses 2^63.
CREATE TABLE t_hilbert_128 (x UInt64, t DateTime64(3, 'UTC'))
ENGINE = MergeTree ORDER BY hilbertEncode128(x, t)
SETTINGS index_granularity = 1;

INSERT INTO t_hilbert_128
SELECT 1000000000000 + (number DIV 32), fromUnixTimestamp64Milli(toInt64(number % 32) - 16, 'UTC') FROM numbers(1024);

SET force_primary_key = 1;
SELECT count() FROM t_hilbert_128 WHERE x >= 1000000000010 AND x <= 1000000000020 AND t >= '1970-01-01 00:00:00.004' AND t <= '1970-01-01 00:00:00.014' SETTINGS max_rows_to_read = 200;
SELECT count() FROM t_hilbert_128 WHERE x = 1000000000010 SETTINGS max_rows_to_read = 64;
SELECT count() FROM t_hilbert_128 WHERE t = '1969-12-31 23:59:59.990' SETTINGS max_rows_to_read = 64;
SELECT count() FROM t_hilbert_128 WHERE t < '1969-12-31 23:59:59.986' AND x > 1000000000030 SETTINGS max_rows_to_read = 16;

SET force_primary_key = 0, max_rows_to_read = 0;
SELECT count() FROM t_hilbert_128 WHERE x >= 1000000000010 AND x <= 1000000000020 AND t >= '1970-01-01 00:00:00.004' AND t <= '1970-01-01 00:00:00.014' SETTINGS analyze_index_with_space_filling_curves = 0;

DROP TABLE t_hilbert_128;

-- The same for `mortonEncode128` with `Int64` and the whole range of `UInt64`. `y` is near the top of `UInt64`, and two
-- other rows are at the corners of the key range.

DROP TABLE IF EXISTS t_morton_128;

CREATE TABLE t_morton_128 (x Int64, y UInt64)
ENGINE = MergeTree ORDER BY mortonEncode128(x, y)
SETTINGS index_granularity = 1;

INSERT INTO t_morton_128 SELECT (number DIV 32) - 16, 18446744073709551552 + number % 32 FROM numbers(1024);
INSERT INTO t_morton_128 VALUES (-9223372036854775808, 0), (9223372036854775807, 18446744073709551615);

SET force_primary_key = 1;
SELECT count() FROM t_morton_128 WHERE x >= -6 AND x <= 4 AND y >= 18446744073709551572 AND y <= 18446744073709551582 SETTINGS max_rows_to_read = 200;
SELECT count() FROM t_morton_128 WHERE x < -16 SETTINGS max_rows_to_read = 8;
SELECT count() FROM t_morton_128 WHERE y > 18446744073709551614 SETTINGS max_rows_to_read = 8;
SELECT count() FROM t_morton_128 WHERE x > 15 AND y < 18446744073709551615 SETTINGS max_rows_to_read = 8;

DROP TABLE t_morton_128;

-- Partition pruning.

SET force_primary_key = 0;

DROP TABLE IF EXISTS t_partition_128;

CREATE TABLE t_partition_128 (x UInt64, y UInt64)
ENGINE = MergeTree PARTITION BY hilbertEncode128(x, y) ORDER BY tuple();

INSERT INTO t_partition_128 SELECT 10000000000 * (number DIV 4), 10000000000 * (number % 4) FROM numbers(16);

SELECT count() FROM t_partition_128 WHERE x = 20000000000 AND y >= 20000000000 SETTINGS force_index_by_date = 1, max_rows_to_read = 2;

DROP TABLE t_partition_128;

-- Skip index pruning.

DROP TABLE IF EXISTS t_skip_index_128;

CREATE TABLE t_skip_index_128 (x UInt64, y Int64, INDEX idx mortonEncode128(x, y) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 4;

INSERT INTO t_skip_index_128 SELECT 10000000000 * (number DIV 32), number % 32 - 16 FROM numbers(1024) ORDER BY mortonEncode128(10000000000 * (number DIV 32), number % 32 - 16);

SELECT count() FROM t_skip_index_128 WHERE x = 50000000000 AND y < 0 SETTINGS force_data_skipping_indices = 'idx', max_rows_to_read = 16;

DROP TABLE t_skip_index_128;

-- A comparison of a date or a time with a constant of another type, like `Date32` with `DateTime`, can cast the argument
-- to their common type. The curve isn't used for a cast of a date or a time argument, but the results must be right.

DROP TABLE IF EXISTS t_date_cast_128;

CREATE TABLE t_date_cast_128 (d Date32, y UInt8)
ENGINE = MergeTree ORDER BY mortonEncode128(d, y) PARTITION BY hilbertEncode128(d, y)
SETTINGS index_granularity = 1;

INSERT INTO t_date_cast_128 SELECT toDate32('2000-01-01') + number DIV 8, number % 8 FROM numbers(64);

SELECT count() FROM t_date_cast_128 WHERE d >= toDateTime('2000-01-07', 'UTC');
SELECT count() FROM t_date_cast_128 WHERE d >= toDateTime('2000-01-07', 'UTC') SETTINGS use_primary_key = 0;
SELECT count() FROM t_date_cast_128 WHERE d < toDateTime64('2000-01-03 00:00:00.5', 3, 'UTC');
SELECT count() FROM t_date_cast_128 WHERE d < toDateTime64('2000-01-03 00:00:00.5', 3, 'UTC') SETTINGS use_primary_key = 0;

DROP TABLE t_date_cast_128;

DROP TABLE IF EXISTS t_date_cast_skip_index_128;

CREATE TABLE t_date_cast_skip_index_128 (
    e Date, t DateTime('UTC'), y UInt8,
    INDEX idx_e hilbertEncode128(e, y) TYPE minmax GRANULARITY 1,
    INDEX idx_t mortonEncode128(t, y) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1;

INSERT INTO t_date_cast_skip_index_128
SELECT toDate('2000-01-01') + number DIV 8, toDateTime('2000-01-01 00:00:00', 'UTC') + number DIV 8, number % 8 FROM numbers(64);

SELECT count() FROM t_date_cast_skip_index_128 WHERE e >= toDateTime('2000-01-07', 'UTC');
SELECT count() FROM t_date_cast_skip_index_128 WHERE t >= toDateTime64('2000-01-01 00:00:05.5', 3, 'UTC') SETTINGS force_data_skipping_indices = 'idx_t', max_rows_to_read = 16;
SELECT count() FROM t_date_cast_skip_index_128 WHERE t <= toDateTime64('2000-01-01 00:00:05.5', 3, 'UTC') SETTINGS force_data_skipping_indices = 'idx_t', max_rows_to_read = 48;

DROP TABLE t_date_cast_skip_index_128;

-- The same with rows at the epoch, the middle of the coordinates of `Date32`, and both ends of `UInt64`.

DROP TABLE IF EXISTS t_date32_hilbert_128;
DROP TABLE IF EXISTS t_date32_morton_128;

CREATE TABLE t_date32_hilbert_128 (d Date32, y UInt64)
ENGINE = MergeTree ORDER BY hilbertEncode128(d, y)
SETTINGS index_granularity = 1;

CREATE TABLE t_date32_morton_128 (d Date32, y UInt64)
ENGINE = MergeTree ORDER BY mortonEncode128(d, y)
SETTINGS index_granularity = 1;

INSERT INTO t_date32_hilbert_128
SELECT toDate32('1970-01-01') + number DIV 4, [0, 1, 18446744073709551614, 18446744073709551615][number % 4 + 1] FROM numbers(64);
INSERT INTO t_date32_morton_128 SELECT * FROM t_date32_hilbert_128;

SELECT count() FROM t_date32_hilbert_128 WHERE d >= toDateTime('1970-01-01', 'UTC');
SELECT count() FROM t_date32_hilbert_128 WHERE d >= toDateTime('1970-01-15', 'UTC');
SELECT count() FROM t_date32_hilbert_128 WHERE d < toDateTime('1970-01-03', 'UTC') AND y = 0;
SELECT count() FROM t_date32_morton_128 WHERE d >= toDateTime('1970-01-01', 'UTC') AND y = 0;
SELECT count() FROM t_date32_morton_128 WHERE d < toDateTime('1970-01-03', 'UTC') AND y = 0;

DROP TABLE t_date32_hilbert_128;
DROP TABLE t_date32_morton_128;

DROP TABLE IF EXISTS t_date32_skip_index_128;

CREATE TABLE t_date32_skip_index_128 (d Date32, y UInt64, INDEX idx hilbertEncode128(d, y) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 2;

INSERT INTO t_date32_skip_index_128 VALUES ('1970-01-01', 0), ('1970-01-01', 18446744073709551615);

SELECT count() FROM t_date32_skip_index_128 WHERE d >= toDateTime('1970-01-01', 'UTC');

DROP TABLE t_date32_skip_index_128;

-- Rows at the smallest and the largest values of narrow types, with the other coordinate at both ends of `UInt64` in
-- every granule.

DROP TABLE IF EXISTS t_type_range_128;

CREATE TABLE t_type_range_128 (
    a Int8, b UInt16, d Date, e Date32, t DateTime('UTC'), y UInt64,
    INDEX idx_a mortonEncode128(a, y) TYPE minmax GRANULARITY 1,
    INDEX idx_b hilbertEncode128(b, y) TYPE minmax GRANULARITY 1,
    INDEX idx_d mortonEncode128(d, y) TYPE minmax GRANULARITY 1,
    INDEX idx_e hilbertEncode128(e, y) TYPE minmax GRANULARITY 1,
    INDEX idx_t hilbertEncode128(t, y) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 2;

INSERT INTO t_type_range_128 VALUES
    (-128, 0, '1970-01-01', '1900-01-01', '1970-01-01 00:00:00', 0),
    (-128, 0, '1970-01-01', '1900-01-01', '1970-01-01 00:00:00', 18446744073709551615),
    (127, 65535, '2149-06-06', '2299-12-31', '2106-02-07 06:28:15', 0),
    (127, 65535, '2149-06-06', '2299-12-31', '2106-02-07 06:28:15', 18446744073709551615);

SELECT count() FROM t_type_range_128 WHERE a <= toInt16(-128) SETTINGS force_data_skipping_indices = 'idx_a';
SELECT count() FROM t_type_range_128 WHERE a >= toInt16(127) SETTINGS force_data_skipping_indices = 'idx_a';
SELECT count() FROM t_type_range_128 WHERE b = toUInt32(0) SETTINGS force_data_skipping_indices = 'idx_b';
SELECT count() FROM t_type_range_128 WHERE b >= toUInt32(65535) SETTINGS force_data_skipping_indices = 'idx_b';
SELECT count() FROM t_type_range_128 WHERE d <= toDate32('1970-01-01');
SELECT count() FROM t_type_range_128 WHERE d >= toDate32('2149-06-06');
SELECT count() FROM t_type_range_128 WHERE e <= toDateTime64('1900-01-01 00:00:00', 0, 'UTC');
SELECT count() FROM t_type_range_128 WHERE e >= toDateTime64('2299-12-31 00:00:00', 0, 'UTC');
SELECT count() FROM t_type_range_128 WHERE t <= toDateTime64('1970-01-01 00:00:00', 3, 'UTC') SETTINGS force_data_skipping_indices = 'idx_t';
SELECT count() FROM t_type_range_128 WHERE t >= toDateTime64('2106-02-07 06:28:15', 3, 'UTC') SETTINGS force_data_skipping_indices = 'idx_t';

DROP TABLE t_type_range_128;

-- A comparison of an integer argument with a `Decimal` constant.

DROP TABLE IF EXISTS t_decimal_cast_64;
DROP TABLE IF EXISTS t_decimal_cast_128;

CREATE TABLE t_decimal_cast_64 (x UInt8, y UInt8, INDEX idx hilbertEncode(x, y) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree PARTITION BY mortonEncode(x, y) ORDER BY mortonEncode(x, y)
SETTINGS index_granularity = 1;

CREATE TABLE t_decimal_cast_128 (x UInt64, y Int64, INDEX idx hilbertEncode128(x, y) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree PARTITION BY mortonEncode128(x, y) ORDER BY mortonEncode128(x, y)
SETTINGS index_granularity = 1;

INSERT INTO t_decimal_cast_64 VALUES (1, 2), (3, 4);
INSERT INTO t_decimal_cast_128 VALUES (1, 2), (3, -4);

SELECT count() FROM t_decimal_cast_64 WHERE x = toDecimal128(1, 1);
SELECT count() FROM t_decimal_cast_64 WHERE x = toDecimal128(1, 1) SETTINGS use_primary_key = 0, use_skip_indexes = 0;
SELECT count() FROM t_decimal_cast_128 WHERE x = toDecimal128(1, 1);
SELECT count() FROM t_decimal_cast_128 WHERE y = toDecimal128(-4, 1) SETTINGS use_primary_key = 0, use_skip_indexes = 0;

DROP TABLE t_decimal_cast_64;
DROP TABLE t_decimal_cast_128;

-- An `AND` of two casts of an argument to `DateTime64` with different time zones.

DROP TABLE IF EXISTS t_time_zones_date_128;
DROP TABLE IF EXISTS t_time_zones_date32_128;

CREATE TABLE t_time_zones_date_128 (d Date, y UInt64, INDEX idx hilbertEncode128(d, y) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree PARTITION BY hilbertEncode128(d, y) ORDER BY mortonEncode128(d, y)
SETTINGS index_granularity = 1;

CREATE TABLE t_time_zones_date32_128 (d Date32, y UInt64, INDEX idx hilbertEncode128(d, y) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree PARTITION BY hilbertEncode128(d, y) ORDER BY mortonEncode128(d, y)
SETTINGS index_granularity = 1;

INSERT INTO t_time_zones_date_128 VALUES ('2000-01-01', 0), ('2000-01-01', 1);
INSERT INTO t_time_zones_date32_128 VALUES ('2000-01-01', 0), ('2000-01-01', 1);

-- Key, partition and skip index.
SELECT count() FROM t_time_zones_date_128 WHERE d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') AND d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT count() FROM t_time_zones_date_128 WHERE d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') AND d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT count() FROM t_time_zones_date_128 WHERE d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') AND d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') SETTINGS use_primary_key = 0, use_skip_indexes = 0;
SELECT count() FROM t_time_zones_date_128 WHERE d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') AND d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') SETTINGS use_primary_key = 0, use_skip_indexes = 0;
SELECT count() FROM t_time_zones_date_128 WHERE d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') AND d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') SETTINGS use_primary_key = 0, use_partition_pruning = 0;
SELECT count() FROM t_time_zones_date_128 WHERE d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') AND d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') SETTINGS use_primary_key = 0, use_partition_pruning = 0;

SELECT count() FROM t_time_zones_date32_128 WHERE d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') AND d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT count() FROM t_time_zones_date32_128 WHERE d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') AND d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT count() FROM t_time_zones_date32_128 WHERE d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') AND d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') SETTINGS use_primary_key = 0, use_skip_indexes = 0;
SELECT count() FROM t_time_zones_date32_128 WHERE d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') AND d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') SETTINGS use_primary_key = 0, use_skip_indexes = 0;
SELECT count() FROM t_time_zones_date32_128 WHERE d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') AND d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') SETTINGS use_primary_key = 0, use_partition_pruning = 0;
SELECT count() FROM t_time_zones_date32_128 WHERE d < toDateTime64('2000-01-01 01:00:00', 3, 'Asia/Tokyo') AND d >= toDateTime64('2000-01-01 00:00:00', 3, 'UTC') SETTINGS use_primary_key = 0, use_partition_pruning = 0;

DROP TABLE t_time_zones_date_128;
DROP TABLE t_time_zones_date32_128;

-- A comparison of a `DateTime64` argument with a constant of another date or time type converts the constant, so the
-- curve prunes.

DROP TABLE IF EXISTS t_datetime64_constants_128;

CREATE TABLE t_datetime64_constants_128 (t DateTime64(3, 'UTC'), y UInt64)
ENGINE = MergeTree ORDER BY hilbertEncode128(t, y)
SETTINGS index_granularity = 1;

INSERT INTO t_datetime64_constants_128
SELECT toDateTime64('2000-01-01 00:00:00', 3, 'UTC') + toIntervalDay(number DIV 8), number % 8 FROM numbers(64);

SET force_primary_key = 1;
SELECT count() FROM t_datetime64_constants_128 WHERE t >= toDateTime('2000-01-07', 'UTC') SETTINGS max_rows_to_read = 20;
SELECT count() FROM t_datetime64_constants_128 WHERE t >= toDateTime64('2000-01-07 00:00:00', 6, 'UTC') SETTINGS max_rows_to_read = 20;
SELECT count() FROM t_datetime64_constants_128 WHERE t >= '2000-01-07' SETTINGS max_rows_to_read = 20;
SELECT count() FROM t_datetime64_constants_128 WHERE t >= toDate('2000-01-07') SETTINGS max_rows_to_read = 20;
SELECT count() FROM t_datetime64_constants_128 WHERE t < toDate('2000-01-03') AND y = 1 SETTINGS max_rows_to_read = 8;
SET force_primary_key = 0;

DROP TABLE t_datetime64_constants_128;
