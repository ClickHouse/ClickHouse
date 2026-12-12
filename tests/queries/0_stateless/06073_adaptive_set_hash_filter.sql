-- A filter of the hashes of the keys stands in front of a table whose absent keys would read cells beyond the cache:
-- a small set whose table could not grow to 8 cells per key fills it with the table, and a partitioned set while its
-- threads fill its buckets. A batch goes through it only when it settles most of a sample of the batch. Sets of
-- strings get it too, because strings of up to 15 bytes have no tag. Each query takes one path; every count matches
-- the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- A small set of 100K keys behind a filter, probed by keys that mostly miss and by keys that all match.
SELECT 'small set behind a filter, misses', count() FROM numbers(1000000) WHERE intHash64(number) IN (SELECT intHash64(number * 1000) FROM numbers(100000));
SELECT 'small set behind a filter, matches', count() FROM numbers(1000000) WHERE intHash64(number % 100000 * 1000) IN (SELECT intHash64(number * 1000) FROM numbers(100000));

-- A small set that grows to 8 cells per key, without a filter.
SELECT 'small set without a filter', count() FROM numbers(1000000) WHERE intHash64(number) IN (SELECT intHash64(number * 1000) FROM numbers(1000));

-- Partitioned sets with cells of 4 and 8 bytes, probed by keys that mostly miss and by keys that all match.
SELECT 'partitioned set of narrow cells', count() FROM numbers(1000000) WHERE toUInt64(intHash32(number)) IN (SELECT toUInt64(intHash32(number * 1000)) FROM numbers(200000));
SELECT 'partitioned set, misses', count() FROM numbers(1000000) WHERE intHash64(number) IN (SELECT intHash64(number * 1000) FROM numbers(150000));
SELECT 'partitioned set, matches', count() FROM numbers(1000000) WHERE intHash64(number % 150000 * 1000) IN (SELECT intHash64(number * 1000) FROM numbers(150000));

-- Sets of strings: probes of short strings that mostly miss and that all match, and probes and keys that mix short
-- strings with long ones, which the filter of tags settles first.
SELECT 'small set of strings behind a filter', count() FROM numbers(1000000) WHERE toString(number) IN (SELECT toString(number * 1000) FROM numbers(50000));
SELECT 'partitioned set of strings, misses', count() FROM numbers(1000000) WHERE toString(number) IN (SELECT toString(number * 1000) FROM numbers(100000));
SELECT 'partitioned set of strings, matches', count() FROM numbers(1000000) WHERE toString(number % 100000 * 1000) IN (SELECT toString(number * 1000) FROM numbers(100000));
SELECT 'partitioned set of strings, mixed', count() FROM numbers(1000000) WHERE if(number % 2, toString(number), concat('https://example.com/', toString(number))) IN (SELECT if(number % 3, toString(number * 7), concat('https://example.com/', toString(number * 7))) FROM numbers(100000));

-- `max_bytes_in_set` counts the table of a set, not the filters in front of it. 1,000 strings, half of them long
-- enough to have tags, fill a small table of 4,096 cells of 16 bytes: 65,536 bytes. A limit of that size stops the
-- table from growing, and the set passes with both filters. One byte less throws.
SELECT 'small set at the byte limit', count() FROM numbers(10000) WHERE if(number % 2, toString(number), concat('https://example.com/', toString(number))) IN (SELECT if(number % 2, toString(number * 7), concat('https://example.com/', toString(number * 7))) FROM numbers(1000))
SETTINGS max_bytes_in_set = 65536;
SELECT 'small set over the byte limit', count() FROM numbers(10000) WHERE if(number % 2, toString(number), concat('https://example.com/', toString(number))) IN (SELECT if(number % 2, toString(number * 7), concat('https://example.com/', toString(number * 7))) FROM numbers(1000))
SETTINGS max_bytes_in_set = 65535; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
