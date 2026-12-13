-- Keys of fixed-size columns without `NULL` pack into one integer, the first column most significant, with
-- each part stored in its own bytes. Every transform of a value keeps its order: signed numbers, floats,
-- dates, `FixedString` and `IPv6` parts, with and without zero bytes above the parts. The set in memory, the
-- set on disk and the analysis of the primary key, which decodes the keys of the set, find the same rows as
-- the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- Numbers of every transform in 13 bytes of a 16-byte key, in memory and on disk.
SELECT 'numbers', count() FROM numbers(300000)
WHERE (toInt8(number % 200 - 100), toUInt16(number % 1000), toInt32(number) - 150000, toFloat32(toFloat64(number) - 150000.5), toDate(number % 30000))
    IN (SELECT toInt8(number * 3 % 200 - 100), toUInt16(number * 3 % 1000), toInt32(number * 3) - 150000, toFloat32(toFloat64(number * 3) - 150000.5), toDate(number * 3 % 30000) FROM numbers(100000));
SELECT 'numbers on disk', count() FROM numbers(300000)
WHERE (toInt8(number % 200 - 100), toUInt16(number % 1000), toInt32(number) - 150000, toFloat32(toFloat64(number) - 150000.5), toDate(number % 30000))
    IN (SELECT toInt8(number * 3 % 200 - 100), toUInt16(number * 3 % 1000), toInt32(number * 3) - 150000, toFloat32(toFloat64(number * 3) - 150000.5), toDate(number * 3 % 30000) FROM numbers(100000))
SETTINGS max_bytes_before_external_set = 1;

-- Two 8-byte numbers fill the 16 bytes of their key.
SELECT 'full width', count() FROM numbers(300000) WHERE (number, toInt64(number) - 150000) IN (SELECT number * 3, toInt64(number * 3) - 150000 FROM numbers(100000));

-- `FixedString` and `IPv6` parts in a 32-byte key.
SELECT 'bytes', count() FROM numbers(300000)
WHERE (toFixedString(toString(number), 6), toIPv6(concat('::ffff:', IPv4NumToString(toUInt32(number)))), toUInt32(number))
    IN (SELECT toFixedString(toString(number * 3), 6), toIPv6(concat('::ffff:', IPv4NumToString(toUInt32(number * 3)))), toUInt32(number * 3) FROM numbers(100000));

-- The analysis of the primary key decodes the keys of the set into values.
DROP TABLE IF EXISTS fixed_size_tuple_keys;
CREATE TABLE fixed_size_tuple_keys (a Int32, b UInt16) ENGINE = MergeTree ORDER BY (a, b) SETTINGS index_granularity = 128;
INSERT INTO fixed_size_tuple_keys SELECT toInt32(number) - 50000, toUInt16(number % 1000) FROM numbers(100000);
SELECT 'primary key', count() FROM fixed_size_tuple_keys
WHERE (a, b) IN (SELECT toInt32(number * 7) - 50000, toUInt16(number * 7 % 1000) FROM numbers(10000))
SETTINGS force_primary_key = 1;
DROP TABLE fixed_size_tuple_keys;
