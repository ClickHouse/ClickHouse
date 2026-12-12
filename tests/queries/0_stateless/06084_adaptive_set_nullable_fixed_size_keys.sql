-- Keys of fixed-size columns pack into one integer, each part in its own bytes (see 06081). `Nullable` columns bring
-- null maps:
-- - With `transform_null_in = 0`, a row with `NULL` is not a key. The rows are packed as if no column were
--   `Nullable`, and the keys of the rows with `NULL` are removed afterwards. A `Nullable` column without `NULL` is
--   its own keys, as the column of its values.
-- - With `transform_null_in = 1`, `NULL` is a value: a flag bit above the value of its column, so the parts below it
--   are off whole bytes, and each part takes a pass that ORs it in at its offset. A part can cross the two words of
--   a key of 128 bits. A part wider than 8 bytes takes the general loop.
-- The probes hold `NULL` too. Each count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SET transform_null_in = 0;
SELECT 'one column with NULL', count() FROM numbers(100000)
WHERE if(number % 7 = 0, NULL, number) IN (SELECT if(number % 3 = 0, NULL, number * 2) FROM numbers(30000));
SELECT 'one column without NULL', count() FROM numbers(100000)
WHERE if(number % 7 = 0, NULL, number) IN (SELECT toNullable(number * 2) FROM numbers(30000));
SELECT 'tuple with NULL', count() FROM numbers(100000)
WHERE (if(number % 7 = 0, NULL, toUInt8(number % 200)), toUInt16(number % 1000))
    IN (SELECT if(number % 3 = 0, NULL, toUInt8(number % 200)), toUInt16(number % 1000) FROM numbers(30000));

SET transform_null_in = 1;

-- 26 bits: a key of 32 bits.
SELECT 'flags in 32 bits', count() FROM numbers(100000)
WHERE (if(number % 7 = 0, NULL, toUInt8(number % 200)), if(number % 11 = 0, NULL, toUInt16(number % 1000)))
    IN (SELECT if(number % 3 = 0, NULL, toUInt8(number % 200)), if(number % 5 = 0, NULL, toUInt16(number % 1000)) FROM numbers(30000));

-- 98 bits: the parts fit the words of a key of 128 bits. Signed numbers and a `FixedString` keep their order.
SELECT 'flags in 128 bits', count() FROM numbers(100000)
WHERE (if(number % 7 = 0, NULL, toInt32(number % 2000) - 1000), if(number % 11 = 0, NULL, toFixedString(toString(number % 100), 2)), toUInt64(number % 5))
    IN (SELECT if(number % 3 = 0, NULL, toInt32(number % 2000) - 1000), if(number % 5 = 0, NULL, toFixedString(toString(number % 100), 2)), toUInt64(number % 5)
        FROM numbers(30000));

-- 73 bits: the value of the `Nullable(UInt64)` crosses from the low word into the high one.
SELECT 'part across words', count() FROM numbers(100000)
WHERE (if(number % 7 = 0, NULL, intHash64(number % 3000)), toUInt8(number % 3))
    IN (SELECT if(number % 3 = 0, NULL, intHash64(number % 3000)), toUInt8(number % 3) FROM numbers(30000));

-- A part of 16 bytes.
SELECT 'wide part', count() FROM numbers(100000)
WHERE (if(number % 7 = 0, NULL, toUInt128(number % 3000)), toUInt8(number % 3))
    IN (SELECT if(number % 3 = 0, NULL, toUInt128(number % 3000)), toUInt8(number % 3) FROM numbers(30000));

-- The set on disk packs its keys and its probes the same way.
SELECT 'flags on disk', count() FROM numbers(100000)
WHERE (if(number % 7 = 0, NULL, toUInt8(number % 200)), if(number % 11 = 0, NULL, toUInt16(number % 1000)))
    IN (SELECT if(number % 3 = 0, NULL, toUInt8(number % 200)), if(number % 5 = 0, NULL, toUInt16(number % 1000)) FROM numbers(30000))
SETTINGS max_bytes_before_external_set = 1;
