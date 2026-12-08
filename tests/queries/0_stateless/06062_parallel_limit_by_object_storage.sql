-- Tags: no-fasttest
-- Tag no-fasttest: Depends on S3

-- Parallel `LIMIT BY` holds back the rows that it keeps before it scatters them also when its input comes
-- straight from files in object storage, which several streams read. The query returns the keys only, and it
-- equals the serial `LIMIT BY`, which the reference holds.

SET allow_parallel_limit_by = 1, max_threads = 4, max_block_size = 1024;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;

-- Four files, so that several streams read them.
INSERT INTO FUNCTION s3(
    s3_conn, filename = currentDatabase() || '/limit_by_{_partition_id}.parquet', format = Parquet, partition_strategy = 'wildcard')
PARTITION BY k % 4
SELECT number % 1000 AS k FROM numbers(100000);

SELECT 'S3', count(), sum(cityHash64(k))
FROM (SELECT k FROM s3(s3_conn, filename = currentDatabase() || '/limit_by_*.parquet', format = Parquet) LIMIT 2 BY k);
