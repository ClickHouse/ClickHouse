-- Parallel `LIMIT BY` holds back the rows that it keeps before it scatters them when its input comes straight
-- from a source that keeps producing rows until it ends: here `Memory` and `Log` tables, read in several
-- streams. The queries return the keys only, and they equal those of the serial `LIMIT BY`, which the
-- reference holds.

SET allow_parallel_limit_by = 1, max_threads = 4, max_block_size = 1024;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;

-- Small blocks, so that the tables are read in several streams.
CREATE TABLE limit_by_memory (k UInt64) ENGINE = Memory;
INSERT INTO limit_by_memory SELECT number % 1000 FROM numbers(100000)
SETTINGS max_insert_block_size = 1024, min_insert_block_size_rows = 1024, min_insert_block_size_bytes = 0;
SELECT 'Memory', count(), sum(cityHash64(k)) FROM (SELECT k FROM limit_by_memory LIMIT 2 BY k);

CREATE TABLE limit_by_log (k UInt64) ENGINE = Log;
INSERT INTO limit_by_log SELECT number % 1000 FROM numbers(100000)
SETTINGS max_insert_block_size = 1024, min_insert_block_size_rows = 1024, min_insert_block_size_bytes = 0;
SELECT 'Log', count(), sum(cityHash64(k)) FROM (SELECT k FROM limit_by_log LIMIT 2 BY k);

DROP TABLE limit_by_memory;
DROP TABLE limit_by_log;
