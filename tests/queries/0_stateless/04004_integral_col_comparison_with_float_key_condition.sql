-- Tags: no-random-settings, no-msan

-- { echo }
SET optimize_move_to_prewhere = 1;
SET optimize_trivial_approximate_count_query = 0;
SET max_insert_threads = 1;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS test_int64;
CREATE TABLE test_int64 (uid Int64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO test_int64 SELECT number FROM numbers(200000);

SELECT count() FROM test_int64 WHERE uid < 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid <= 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid > 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid >= 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid = 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid != 100000.5;

SELECT count() FROM test_int64 WHERE uid < 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid > 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid = 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid < -0.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid > (1.0 / 0.0) SETTINGS force_primary_key = 1, max_rows_to_read = 1;

-- Int64 exact
SELECT count() FROM test_int64 WHERE uid < 100000.0 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid <= 100000.0 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid > 100000.0 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid >= 100000.0 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int64 WHERE uid = 100000.0 SETTINGS force_primary_key = 1, max_rows_to_read = 8192;
SELECT count() FROM test_int64 WHERE uid != 100000.0 SETTINGS force_primary_key = 1, max_rows_to_read = 204800;

-- Int64 negative fractional
SELECT count() FROM test_int64 WHERE uid < -0.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid <= -0.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid > -0.5 SETTINGS force_primary_key = 1, max_rows_to_read = 204800;
SELECT count() FROM test_int64 WHERE uid >= -0.5 SETTINGS force_primary_key = 1, max_rows_to_read = 204800;
SELECT count() FROM test_int64 WHERE uid = -0.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid != -0.5;

-- Int64 +Inf
SELECT count() FROM test_int64 WHERE uid < (1.0 / 0.0);
SELECT count() FROM test_int64 WHERE uid <= (1.0 / 0.0);
SELECT count() FROM test_int64 WHERE uid > (1.0 / 0.0) SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid >= (1.0 / 0.0) SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid = (1.0 / 0.0) SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid != (1.0 / 0.0);

-- Int64 -Inf
SELECT count() FROM test_int64 WHERE uid < (-1.0 / 0.0) SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid <= (-1.0 / 0.0) SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid > (-1.0 / 0.0);
SELECT count() FROM test_int64 WHERE uid >= (-1.0 / 0.0);
SELECT count() FROM test_int64 WHERE uid = (-1.0 / 0.0) SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64 WHERE uid != (-1.0 / 0.0);

DROP TABLE IF EXISTS test_uint64;
CREATE TABLE test_uint64 (uid UInt64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO test_uint64 SELECT number FROM numbers(200000);

-- UInt64 fractional
SELECT count() FROM test_uint64 WHERE uid < 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_uint64 WHERE uid <= 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_uint64 WHERE uid > 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_uint64 WHERE uid >= 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_uint64 WHERE uid = 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64 WHERE uid != 100000.5;

-- UInt64 below min
SELECT count() FROM test_uint64 WHERE uid < -1.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64 WHERE uid <= -1.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64 WHERE uid > -1.5;
SELECT count() FROM test_uint64 WHERE uid >= -1.5;
SELECT count() FROM test_uint64 WHERE uid = -1.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64 WHERE uid != -1.5;

SELECT count() FROM test_uint64 WHERE uid < 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_uint64 WHERE uid > 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_uint64 WHERE uid < -1.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64 WHERE uid = -1.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64 WHERE uid = -0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 8192;

-- UInt64 signed zero
SELECT count() FROM test_uint64 WHERE uid < -0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64 WHERE uid <= -0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 8192;
SELECT count() FROM test_uint64 WHERE uid > -0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 204800;
SELECT count() FROM test_uint64 WHERE uid >= -0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 204800;
SELECT count() FROM test_uint64 WHERE uid = -0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 8192;
SELECT count() FROM test_uint64 WHERE uid != -0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 204800;

SELECT count() FROM test_uint64 WHERE uid < +0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64 WHERE uid <= +0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 8192;
SELECT count() FROM test_uint64 WHERE uid > +0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 204800;
SELECT count() FROM test_uint64 WHERE uid >= +0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 204800;
SELECT count() FROM test_uint64 WHERE uid = +0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 8192;
SELECT count() FROM test_uint64 WHERE uid != +0.0 SETTINGS force_primary_key = 1, max_rows_to_read = 204800;

DROP TABLE IF EXISTS test_int32;
CREATE TABLE test_int32 (uid Int32) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO test_int32 SELECT number FROM numbers(200000);

-- Int32 fractional
SELECT count() FROM test_int32 WHERE uid < 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_int32 WHERE uid > 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 106496;

DROP TABLE IF EXISTS test_int8;
CREATE TABLE test_int8 (uid Int8) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO test_int8 SELECT toInt8(number - 128) FROM numbers(256);

-- Int8 above max
SELECT count() FROM test_int8 WHERE uid < 200.5;
SELECT count() FROM test_int8 WHERE uid <= 200.5;
SELECT count() FROM test_int8 WHERE uid > 200.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int8 WHERE uid >= 200.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int8 WHERE uid = 200.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int8 WHERE uid != 200.5;

-- Int8 below min
SELECT count() FROM test_int8 WHERE uid < -200.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int8 WHERE uid <= -200.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int8 WHERE uid > -200.5;
SELECT count() FROM test_int8 WHERE uid >= -200.5;
SELECT count() FROM test_int8 WHERE uid = -200.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int8 WHERE uid != -200.5;

-- Int8 in-range fractional
SELECT count() FROM test_int8 WHERE uid < 50.5 SETTINGS force_primary_key = 1, max_rows_to_read = 256;
SELECT count() FROM test_int8 WHERE uid > 50.5 SETTINGS force_primary_key = 1, max_rows_to_read = 256;

DROP TABLE IF EXISTS test_uint8;
CREATE TABLE test_uint8 (uid UInt8) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO test_uint8 SELECT number FROM numbers(256);

-- UInt8 above max
SELECT count() FROM test_uint8 WHERE uid < 300.5;
SELECT count() FROM test_uint8 WHERE uid > 300.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint8 WHERE uid = 300.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;

-- UInt8 in-range fractional
SELECT count() FROM test_uint8 WHERE uid < 100.5 SETTINGS force_primary_key = 1, max_rows_to_read = 256;
SELECT count() FROM test_uint8 WHERE uid > 100.5 SETTINGS force_primary_key = 1, max_rows_to_read = 256;

DROP TABLE IF EXISTS test_negation;
CREATE TABLE test_negation (uid Int64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO test_negation SELECT number FROM numbers(200000);

-- Negation
SELECT count() FROM test_negation WHERE NOT (uid < 100000.5) SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_negation WHERE NOT (uid > 100000.5) SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_negation WHERE NOT (uid = 100000.5);
SELECT count() FROM test_negation WHERE NOT (uid != 100000.5) SETTINGS force_primary_key = 1, max_rows_to_read = 1;

DROP TABLE IF EXISTS test_int64_boundary;
CREATE TABLE test_int64_boundary (uid Int64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_int64_boundary VALUES (-1), (0), (9223372036854775807);

-- Int64 max boundary
SELECT count() FROM test_int64_boundary WHERE uid < 9223372036854775808.0;
SELECT count() FROM test_int64_boundary WHERE uid >= 9223372036854775808.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;

DROP TABLE IF EXISTS test_uint64_boundary;
CREATE TABLE test_uint64_boundary (uid UInt64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_uint64_boundary VALUES (0), (9223372036854775808), (18446744073709551615);

-- UInt64 max boundary
SELECT count() FROM test_uint64_boundary WHERE uid < 18446744073709551616.0;
SELECT count() FROM test_uint64_boundary WHERE uid >= 18446744073709551616.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;

DROP TABLE IF EXISTS test_int64_boundary;
CREATE TABLE test_int64_boundary (uid Int64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_int64_boundary VALUES (-9223372036854775808), (-1), (0), (9223372036854775807);

-- Int64 above max
SELECT count() FROM test_int64_boundary WHERE uid < 9223372036854775808.0;
SELECT count() FROM test_int64_boundary WHERE uid <= 9223372036854775808.0;
SELECT count() FROM test_int64_boundary WHERE uid > 9223372036854775808.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64_boundary WHERE uid >= 9223372036854775808.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64_boundary WHERE uid = 9223372036854775808.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64_boundary WHERE uid != 9223372036854775808.0;

-- Int64 below min
SELECT count() FROM test_int64_boundary WHERE uid < -9223372036854777856.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64_boundary WHERE uid <= -9223372036854777856.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64_boundary WHERE uid > -9223372036854777856.0;
SELECT count() FROM test_int64_boundary WHERE uid >= -9223372036854777856.0;
SELECT count() FROM test_int64_boundary WHERE uid = -9223372036854777856.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64_boundary WHERE uid != -9223372036854777856.0;

DROP TABLE IF EXISTS test_uint64_boundary;
CREATE TABLE test_uint64_boundary (uid UInt64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_uint64_boundary VALUES (0), (1), (9223372036854775808), (18446744073709551615);

-- UInt64 above max
SELECT count() FROM test_uint64_boundary WHERE uid < 18446744073709551616.0;
SELECT count() FROM test_uint64_boundary WHERE uid <= 18446744073709551616.0;
SELECT count() FROM test_uint64_boundary WHERE uid > 18446744073709551616.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64_boundary WHERE uid >= 18446744073709551616.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64_boundary WHERE uid = 18446744073709551616.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint64_boundary WHERE uid != 18446744073709551616.0;

DROP TABLE IF EXISTS test_constest_left;
CREATE TABLE test_constest_left (uid Int64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO test_constest_left SELECT number FROM numbers(200000);

-- Const left Int64
SELECT count() FROM test_constest_left WHERE 100000.5 > uid SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_constest_left WHERE 100000.5 >= uid SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_constest_left WHERE 100000.5 < uid SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_constest_left WHERE 100000.5 <= uid SETTINGS force_primary_key = 1, max_rows_to_read = 106496;
SELECT count() FROM test_constest_left WHERE 100000.5 = uid SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_constest_left WHERE 100000.5 != uid;

DROP TABLE IF EXISTS test_nullable_int64;
CREATE TABLE test_nullable_int64 (uid Nullable(Int64)) ENGINE = MergeTree ORDER BY uid SETTINGS allow_nullable_key = 1, index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_nullable_int64 VALUES (NULL), (-1), (0), (100000), (100001), (9223372036854775807);

-- Nullable Int64
SELECT count() FROM test_nullable_int64 WHERE uid < 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 3;
SELECT count() FROM test_nullable_int64 WHERE uid <= 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 3;
SELECT count() FROM test_nullable_int64 WHERE uid > 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 3;
SELECT count() FROM test_nullable_int64 WHERE uid >= 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 3;
SELECT count() FROM test_nullable_int64 WHERE uid = 100000.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_nullable_int64 WHERE uid != 100000.5;
SELECT count() FROM test_nullable_int64 WHERE uid < (1.0 / 0.0);
SELECT count() FROM test_nullable_int64 WHERE uid >= (1.0 / 0.0) SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_nullable_int64 WHERE uid < 9223372036854775808.0;
SELECT count() FROM test_nullable_int64 WHERE uid >= 9223372036854775808.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;

DROP TABLE IF EXISTS test_nullable_uint8_second_key;
CREATE TABLE test_nullable_uint8_second_key (a UInt64, b Nullable(UInt8)) ENGINE = MergeTree ORDER BY (a, b) SETTINGS allow_nullable_key = 1, index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_nullable_uint8_second_key VALUES (1, 1), (2, NULL), (3, 3), (4, NULL);

-- Nullable UInt8 as a second key column: a comparison folded to a constant must not count NULL key rows as exact matches
SELECT count() FROM test_nullable_uint8_second_key WHERE a >= 2 AND b != 2.5 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, use_query_condition_cache = 0;
SELECT count() FROM test_nullable_uint8_second_key WHERE a >= 2 AND b > -1.0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, use_query_condition_cache = 0;
SELECT count() FROM test_nullable_uint8_second_key WHERE a >= 2 AND b < 256.0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, use_query_condition_cache = 0;
SELECT count() FROM test_nullable_uint8_second_key WHERE a >= 2 AND NOT (b = 2.5) SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, use_query_condition_cache = 0;
SELECT count() FROM test_nullable_uint8_second_key WHERE a >= 2 AND NOT (b != 2.5) SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, use_query_condition_cache = 0;
SELECT count() FROM test_nullable_uint8_second_key WHERE a >= 2 AND b != 2.5 SETTINGS optimize_use_implicit_projections = 0, use_query_condition_cache = 0;
SELECT count() FROM test_nullable_uint8_second_key WHERE a >= 2 AND b = 2.5 SETTINGS force_primary_key = 1, max_rows_to_read = 2;
-- The same with a `_part_offset` condition instead of a condition on the first key column
SELECT count() FROM test_nullable_uint8_second_key WHERE _part_offset >= 1 AND b != 2.5 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, use_query_condition_cache = 0;
SELECT count() FROM test_nullable_uint8_second_key WHERE _part_offset >= 1 AND b > -1.0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, use_query_condition_cache = 0;
SELECT count() FROM test_nullable_uint8_second_key WHERE _part_offset >= 1 AND b != 2.5 SETTINGS optimize_use_implicit_projections = 0, use_query_condition_cache = 0;
-- Without exact ranges, the folded comparison keeps the binary search of the index analysis
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT a FROM test_nullable_uint8_second_key WHERE a >= 2 AND b != 2.5 SETTINGS optimize_use_implicit_projections = 0, use_query_condition_cache = 0) WHERE explain ILIKE '%Search Algorithm%';

DROP TABLE IF EXISTS test_int64_2pow53;
CREATE TABLE test_int64_2pow53 (uid Int64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_int64_2pow53 VALUES (9007199254740991), (9007199254740992), (9007199254740993), (9007199254740994);

-- Int64 2^53 rounding
SELECT count() FROM test_int64_2pow53 WHERE uid = 9007199254740993.0 SETTINGS force_primary_key = 1, max_rows_to_read = 2;
SELECT count() FROM test_int64_2pow53 WHERE uid != 9007199254740993.0 SETTINGS force_primary_key = 1, max_rows_to_read = 4;
SELECT count() FROM test_int64_2pow53 WHERE uid < 9007199254740993.0 SETTINGS force_primary_key = 1, max_rows_to_read = 2;
SELECT count() FROM test_int64_2pow53 WHERE uid >= 9007199254740993.0 SETTINGS force_primary_key = 1, max_rows_to_read = 4;

DROP TABLE IF EXISTS test_int64_2pow52_fractional;
CREATE TABLE test_int64_2pow52_fractional (uid Int64) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_int64_2pow52_fractional VALUES (4503599627370494), (4503599627370495), (4503599627370496), (4503599627370497);

-- Int64 2^52 fractional
SELECT count() FROM test_int64_2pow52_fractional WHERE uid = 4503599627370495.5 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int64_2pow52_fractional WHERE uid != 4503599627370495.5;
SELECT count() FROM test_int64_2pow52_fractional WHERE uid < 4503599627370495.5 SETTINGS force_primary_key = 1, max_rows_to_read = 2;
SELECT count() FROM test_int64_2pow52_fractional WHERE uid >= 4503599627370495.5 SETTINGS force_primary_key = 1, max_rows_to_read = 3;

DROP TABLE IF EXISTS test_int32_boundary;
CREATE TABLE test_int32_boundary (uid Int32) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_int32_boundary VALUES (-2147483648), (-1), (0), (2147483647);

-- Int32 above max
SELECT count() FROM test_int32_boundary WHERE uid < 2147483648.0;
SELECT count() FROM test_int32_boundary WHERE uid <= 2147483648.0;
SELECT count() FROM test_int32_boundary WHERE uid > 2147483648.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int32_boundary WHERE uid >= 2147483648.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int32_boundary WHERE uid = 2147483648.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int32_boundary WHERE uid != 2147483648.0;

-- Int32 below min
SELECT count() FROM test_int32_boundary WHERE uid < -2147483649.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int32_boundary WHERE uid <= -2147483649.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int32_boundary WHERE uid > -2147483649.0;
SELECT count() FROM test_int32_boundary WHERE uid >= -2147483649.0;
SELECT count() FROM test_int32_boundary WHERE uid = -2147483649.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int32_boundary WHERE uid != -2147483649.0;

DROP TABLE IF EXISTS test_int16_boundary;
CREATE TABLE test_int16_boundary (uid Int16) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_int16_boundary VALUES (-32768), (-1), (0), (32767);

-- Int16 above max
SELECT count() FROM test_int16_boundary WHERE uid < 32768.0;
SELECT count() FROM test_int16_boundary WHERE uid <= 32768.0;
SELECT count() FROM test_int16_boundary WHERE uid > 32768.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int16_boundary WHERE uid >= 32768.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int16_boundary WHERE uid = 32768.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int16_boundary WHERE uid != 32768.0;

-- Int16 below min
SELECT count() FROM test_int16_boundary WHERE uid < -32769.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int16_boundary WHERE uid <= -32769.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int16_boundary WHERE uid > -32769.0;
SELECT count() FROM test_int16_boundary WHERE uid >= -32769.0;
SELECT count() FROM test_int16_boundary WHERE uid = -32769.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_int16_boundary WHERE uid != -32769.0;


DROP TABLE IF EXISTS test_uint16_boundary;
CREATE TABLE test_uint16_boundary (uid UInt16) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_uint16_boundary VALUES (0), (1), (65535);

-- UInt16 above max
SELECT count() FROM test_uint16_boundary WHERE uid < 65536.0;
SELECT count() FROM test_uint16_boundary WHERE uid <= 65536.0;
SELECT count() FROM test_uint16_boundary WHERE uid > 65536.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint16_boundary WHERE uid >= 65536.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint16_boundary WHERE uid = 65536.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint16_boundary WHERE uid != 65536.0;

-- UInt16 below min
SELECT count() FROM test_uint16_boundary WHERE uid < -1.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint16_boundary WHERE uid <= -1.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint16_boundary WHERE uid > -1.0;
SELECT count() FROM test_uint16_boundary WHERE uid >= -1.0;
SELECT count() FROM test_uint16_boundary WHERE uid = -1.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint16_boundary WHERE uid != -1.0;

DROP TABLE IF EXISTS test_uint32_boundary;
CREATE TABLE test_uint32_boundary (uid UInt32) ENGINE = MergeTree ORDER BY uid SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO test_uint32_boundary VALUES (0), (1), (4294967295);

-- UInt32 above max
SELECT count() FROM test_uint32_boundary WHERE uid < 4294967296.0;
SELECT count() FROM test_uint32_boundary WHERE uid <= 4294967296.0;
SELECT count() FROM test_uint32_boundary WHERE uid > 4294967296.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint32_boundary WHERE uid >= 4294967296.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint32_boundary WHERE uid = 4294967296.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint32_boundary WHERE uid != 4294967296.0;

-- UInt32 below min
SELECT count() FROM test_uint32_boundary WHERE uid < -1.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint32_boundary WHERE uid <= -1.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint32_boundary WHERE uid > -1.0;
SELECT count() FROM test_uint32_boundary WHERE uid >= -1.0;
SELECT count() FROM test_uint32_boundary WHERE uid = -1.0 SETTINGS force_primary_key = 1, max_rows_to_read = 1;
SELECT count() FROM test_uint32_boundary WHERE uid != -1.0;
