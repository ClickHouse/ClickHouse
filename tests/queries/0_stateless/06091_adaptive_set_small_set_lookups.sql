-- A small set looks its keys up in batches. A table that the keys fill to more than a quarter, as the table of 100,000
-- keys behind a filter, prefetches the cells of the keys ahead and tests the home cell and the next one with one
-- branch; some chains are longer, and the key 0 is kept apart from the cells. Each count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT 'fuller table', count() FROM numbers(400000)
WHERE if(number % 1000 = 0, 0, intHash64(number % 200000)) IN (SELECT if(number = 0, 0, intHash64(number)) FROM numbers(100000));
