-- The tables and the set on disk hold the whole fingerprints of long strings and of tagged rows, with their tags, so
-- a lookup compares the tag as well. A probe computes the tag of each row: the blocks that test the filter of tags
-- compute it first, and the blocks that skip the filter, as when all probes match, compute it with the hash. Each
-- count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- Long strings whose probes all match, in a small set and in a partitioned set.
SELECT 'long strings, small set', count() FROM numbers(100000)
WHERE concat('https://example.com/', toString(number % 1000)) IN (SELECT concat('https://example.com/', toString(number)) FROM numbers(1000));
SELECT 'long strings, partitioned set', count() FROM numbers(1000000)
WHERE concat('https://example.com/', toString(number % 100000)) IN (SELECT concat('https://example.com/', toString(number)) FROM numbers(100000));

-- A small set of tagged rows goes to disk with the keys of its table when the query first probes it.
SELECT 'tagged rows, small set on disk', count() FROM numbers(100000)
WHERE (number, toString(number)) IN (SELECT number * 1003, toString(number * 1003) FROM numbers(1000))
SETTINGS max_bytes_before_external_set = 1, max_untracked_memory = 0, max_block_size = 10000, log_comment = '06080_tagged_rows_on_disk';

SYSTEM FLUSH LOGS query_log;
SELECT 'spilled', ProfileEvents['SetsSpilledToDisk'] FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment = '06080_tagged_rows_on_disk' AND type = 'QueryFinish';
