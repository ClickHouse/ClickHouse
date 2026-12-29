-- A set of 3M keys takes millions of cells, so a filter of 2 bits per cell would exceed half of the
-- second-level cache. The set gets a split block Bloom filter instead, which the threads fill along with
-- the buckets of the table. The probes mostly miss, and the count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT 'filter of blocks', count() FROM numbers_mt(3000000) WHERE intHash64(number) IN (SELECT intHash64(number * 1000) FROM numbers_mt(3000000));
