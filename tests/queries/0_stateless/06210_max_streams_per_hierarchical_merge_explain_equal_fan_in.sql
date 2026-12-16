-- `EXPLAIN PIPELINE` shows every layer of a hierarchical merge separately,
-- even when the layers have the same fan-in.

-- The pipeline width must stay `max_threads`; the free-memory limiter lowers it under load.
SET max_threads_min_free_memory_per_thread = 0;

SELECT '-- 4 streams, at most 2 per merger --';
SELECT trimLeft(explain)
FROM (EXPLAIN PIPELINE SELECT number FROM numbers_mt(1000000) ORDER BY number
    SETTINGS max_threads = 4, max_streams_per_hierarchical_merge = 2)
WHERE explain LIKE '%MergingSortedTransform%';

SELECT '-- 8 streams, at most 2 per merger --';
SELECT trimLeft(explain)
FROM (EXPLAIN PIPELINE SELECT number FROM numbers_mt(1000000) ORDER BY number
    SETTINGS max_threads = 8, max_streams_per_hierarchical_merge = 2)
WHERE explain LIKE '%MergingSortedTransform%';
