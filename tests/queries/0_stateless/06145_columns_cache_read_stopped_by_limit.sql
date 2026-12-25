-- Tags: no-parallel
-- no-parallel: the repeat read must find what the first read wrote to the columns cache, which is server-wide.
-- `SYSTEM DROP COLUMNS CACHE` drops the entries of every test, and the tests that fill the cache at the same time
-- lower its admission probability, so that the first read may write nothing to it.

-- A read in blocks smaller than a stripe of the columns cache copies the granules it reads, to write them to the
-- cache as one entry. When `LIMIT` stops the read before the end of its task, the granules copied so far are still
-- written: otherwise every run of such a query pays for the copies and never finds anything in the cache.

DROP TABLE IF EXISTS t_columns_cache_limit;
CREATE TABLE t_columns_cache_limit (k UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
-- Strings of the same length: a randomized setting of the table can reverse the order of the key.
INSERT INTO t_columns_cache_limit SELECT number, leftPad(toString(number), 8, '0') FROM numbers(200000);

-- `clickhouse-test` randomizes the reads from and writes to the columns cache: the repeat read hits only with both.
SET use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
-- A block is a granule, and a stripe of the columns cache holds eight of them.
SET max_threads = 1, max_block_size = 8192, preferred_block_size_bytes = 0;
-- `enable_parallel_replicas = 0`: with parallel replicas another replica may do the reads,
-- and their `ProfileEvents` never reach the `query_log` rows checked below.
SET enable_parallel_replicas = 0;

-- The tests that ran before may have lowered the admission probability of the cache; dropping the cache resets it.
SYSTEM DROP COLUMNS CACHE;

-- The limit is reached in the third granule of a part of 25.
SELECT count(), sum(length(s)) FROM (SELECT s FROM t_columns_cache_limit LIMIT 20000) SETTINGS log_comment = '06145_first';

-- The granules read to their end are in the cache, and not the rest of the part.
SELECT count() > 0, sum(rows) BETWEEN 16384 AND 65536
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_limit' AND column = 's';

SELECT count(), sum(length(s)) FROM (SELECT s FROM t_columns_cache_limit LIMIT 20000) SETTINGS log_comment = '06145_second';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ColumnsCacheHits'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06145_first', '06145_second')
ORDER BY log_comment;

DROP TABLE t_columns_cache_limit;
