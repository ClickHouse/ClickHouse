-- Parallel `LIMIT BY` holds back no rows of a `STREAM`, which waits for new rows after the existing ones: a held
-- row would wait as long as the stream, and the break at the timeout would lose it. The table has one key, so
-- the query returns a single row.
SET enable_streaming_queries = 1, enable_parallel_replicas = 0;
SET allow_parallel_limit_by = 1, max_threads = 4;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;

-- Four parts, read in several streams.
CREATE TABLE limit_by_stream (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v PARTITION BY v % 4;
INSERT INTO limit_by_stream SELECT 0, number FROM numbers(4000);

SELECT k FROM limit_by_stream STREAM LIMIT 1 BY k SETTINGS max_execution_time = 1, timeout_overflow_mode = 'break';

DROP TABLE limit_by_stream;
