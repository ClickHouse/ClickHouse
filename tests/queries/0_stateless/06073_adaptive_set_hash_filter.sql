-- The filter can reject a missing key before a lookup in the hash table. The counts include both
-- batches with mostly misses and batches with mostly matches.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- A small set of 100K keys behind a filter, probed by keys that mostly miss and by keys that all match.
SELECT 'small set behind a filter, misses', count() FROM numbers(200000) WHERE intHash64(number) IN (SELECT intHash64(number * 1000) FROM numbers(100000));
SELECT 'small set behind a filter, matches', count() FROM numbers(200000) WHERE intHash64(number % 100000 * 1000) IN (SELECT intHash64(number * 1000) FROM numbers(100000));

-- A small set that grows to 8 cells per key, without a filter.
SELECT 'small set without a filter', count() FROM numbers(200000) WHERE intHash64(number) IN (SELECT intHash64(number * 1000) FROM numbers(1000));

-- Partitioned sets with cells of 4 and 8 bytes, probed by keys that mostly miss and by keys that all match.
SELECT 'partitioned set of narrow cells', count() FROM numbers(200000) WHERE toUInt64(intHash32(number)) IN (SELECT toUInt64(intHash32(number * 1000)) FROM numbers(200000));
SELECT 'partitioned set, misses', count() FROM numbers(200000) WHERE intHash64(number) IN (SELECT intHash64(number * 1000) FROM numbers(150000));
SELECT 'partitioned set, matches', count() FROM numbers(200000) WHERE intHash64(number % 150000 * 1000) IN (SELECT intHash64(number * 1000) FROM numbers(150000));
