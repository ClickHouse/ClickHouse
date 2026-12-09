-- Parallel `LIMIT BY` and the preliminary `DISTINCT` join the rows that they keep into larger chunks. A column that is
-- constant in the header stays constant in the joined chunks: copied into every row, the 100 KB constant `s` would
-- take 100 MB in 1000 rows.

SET max_threads = 4, max_block_size = 8192;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;

-- The scatter of `LIMIT BY` joins the rows that it keeps.
SELECT count() FROM (SELECT repeat('x', 100000) AS s, intDiv(number, 10) AS k FROM numbers_mt(100000) LIMIT 1 BY s, k)
SETTINGS allow_parallel_limit_by = 1, max_memory_usage = '100M';

-- The preliminary `DISTINCT` of every stream joins the rows that it keeps.
SELECT count() FROM (SELECT DISTINCT repeat('x', 100000) AS s, intDiv(number, 10) AS k FROM numbers_mt(100000))
SETTINGS max_memory_usage = '100M';
