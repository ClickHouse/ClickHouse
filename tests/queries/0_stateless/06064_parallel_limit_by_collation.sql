-- Tags: no-fasttest
-- Tag no-fasttest: needs ICU for the collation

-- A collation sorts strings in another order than their bytes, so parallel `LIMIT BY` drops no row before the
-- sort of a stream by the first bytes of such a sort column. It still counts the first rows of every key of
-- the sorted streams, and returns the keys and the sort values of the serial `LIMIT BY`, which the reference
-- holds.

SET allow_parallel_limit_by = 1, max_threads = 4, max_block_size = 1024;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;

SELECT count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, if(number % 2 = 0, 'a', 'B') || toString(cityHash64(number) % 1000) AS o FROM numbers_mt(20000) ORDER BY o COLLATE 'en' LIMIT 2 OFFSET 1 BY k);
SELECT countIf(explain LIKE '%RecentKeysFilterTransform%') FROM (EXPLAIN PIPELINE SELECT number % 100 AS k, toString(number) AS o FROM numbers_mt(20000) ORDER BY o COLLATE 'en' LIMIT 2 OFFSET 1 BY k);
