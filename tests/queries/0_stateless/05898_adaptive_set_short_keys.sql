-- A set whose key is one number of 1 or 2 bytes takes the adaptive build: each stream inserts its keys into a table of
-- its own with a byte for each possible key, and the tables of the streams combine into the keys of the set. Small
-- blocks give several streams.

SET enable_adaptive_set = 1, max_threads = 4, max_block_size = 1000;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;

-- Keys of 1 byte: 64 of the 256 values.
SELECT count() FROM numbers(1000) WHERE toUInt8(number) IN (SELECT toUInt8(number * 4) FROM numbers_mt(20000))
SETTINGS max_rows_in_set = 64, set_overflow_mode = 'throw';

-- Keys of 2 bytes, signed, so that negative keys take the upper half of the table of a stream.
SELECT count() FROM numbers(70000) WHERE toInt16(number) IN (SELECT toInt16(number * 5 - 30000) FROM numbers_mt(20000));

-- The table includes only the used, non-null dictionary values.
SELECT count() FROM numbers(10) WHERE toUInt8(number) IN
    (SELECT toLowCardinality(if(number % 2 = 0, NULL, toUInt8(number))) FROM numbers(8))
SETTINGS transform_null_in = 0;

-- Rows whose keys are all `NULL` leave the empty table of the set, whose size counts against the limit.
SELECT count() FROM numbers(10) WHERE toUInt8(number) IN (SELECT CAST(NULL, 'Nullable(UInt8)') FROM numbers(10))
SETTINGS transform_null_in = 0, max_bytes_in_set = 1, max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- An empty subquery finishes without inserting a block or checking table capacity.
SELECT count() FROM numbers(10) WHERE toUInt8(number) IN (SELECT toUInt8(number) FROM numbers(0))
SETTINGS max_bytes_in_set = 1, max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;

-- A large input with only null keys fits in the ordinary empty table.
SELECT count() FROM numbers(10) WHERE toUInt32(number) IN
    (SELECT materialize(NULL::Nullable(UInt32)) FROM numbers(300000))
SETTINGS transform_null_in = 0, max_bytes_in_set = 8192, max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;

-- The elements of the set, which the analysis of the primary key reads.
DROP TABLE IF EXISTS t_adaptive_set_small_key;
CREATE TABLE t_adaptive_set_small_key (k UInt16) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_adaptive_set_small_key SELECT number FROM numbers(65536);
SELECT count() FROM t_adaptive_set_small_key WHERE k IN (SELECT toUInt16(number * 7) FROM numbers_mt(1000));
DROP TABLE t_adaptive_set_small_key;

-- A limit that throws counts the distinct keys.
SELECT count() FROM numbers(10) WHERE toUInt8(number) IN (SELECT toUInt8(number) FROM numbers_mt(20000)) SETTINGS max_rows_in_set = 100, set_overflow_mode = 'throw'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
