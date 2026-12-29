-- The streams of the build hold the chunks of a subquery while these take at most 1 MiB, and one thread then fills a
-- small set from them. A chunk counts the memory that its columns allocate, which is what holding it keeps: a filter
-- that keeps one row of each block leaves columns with room for the whole block. Holding every such chunk would take
-- about 120 MiB, more than twice the limit of the query, while the streams route their keys after the first chunks.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT 'filtered chunks', count() FROM numbers(1000)
WHERE number * 65536 IN (SELECT number FROM numbers_mt(16000000) WHERE number % 65536 = 0)
SETTINGS max_block_size = 65536, max_memory_usage = '50Mi';
