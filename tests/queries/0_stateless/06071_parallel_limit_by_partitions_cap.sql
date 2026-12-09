-- The sorting partitioned for `LIMIT BY` uses at most 64 partitions, however many threads it has, so that the
-- pieces that every stream sends to every partition stay few. The result equals that of the serial `LIMIT BY`.

SET allow_parallel_limit_by = 1, max_threads = 100, max_block_size = 1024;
-- The free-memory limit would lower the stream count on a loaded server.
SET max_threads_min_free_memory_per_thread = 0;

SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT number % 1000 AS k, number AS v FROM numbers_mt(1000000) ORDER BY k, v DESC LIMIT 2 BY k)
WHERE explain LIKE '%ScatterByPartitionTransform%';
SELECT count(), sum(cityHash64(k, v)) FROM (SELECT number % 1000 AS k, number AS v FROM numbers_mt(1000000) ORDER BY k, v DESC LIMIT 2 BY k);
