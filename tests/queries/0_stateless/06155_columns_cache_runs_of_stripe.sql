-- Tags: no-parallel
-- no-parallel: the repeat read must find what the first read wrote to the columns cache, which is server-wide.
-- `SYSTEM DROP COLUMNS CACHE` drops the entries of every test, and the tests that fill the cache at the same time
-- lower its admission probability, so that the first read may write nothing to it.

-- A read of the ranges that an index selects leaves granules of a stripe of the columns cache unread. The entry of
-- the stripe holds every run of granules that was read, not only one of them: a repeat of the read finds all its
-- granules in the cache, and a read of other granules of the stripe adds them to the entry. A read that takes the
-- rows of several runs in one block writes them back as one run, which the next read shares with the cache.

DROP TABLE IF EXISTS t_columns_cache_runs;
CREATE TABLE t_columns_cache_runs (k UInt64, skip UInt8, s String, INDEX idx_skip skip TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

-- 24 granules, three stripes of the columns cache, and `skip` is 0 in every other granule. The number of rows is a
-- multiple of the granule, and the strings have the same length: a randomized setting of the table can reverse the
-- order of the key. One part, so that the granules begin at the multiples of 8192 whatever the blocks of the insert.
INSERT INTO t_columns_cache_runs SELECT number, intDiv(number, 8192) % 2, leftPad(toString(number), 8, '0') FROM numbers(196608);
OPTIMIZE TABLE t_columns_cache_runs FINAL;

-- `clickhouse-test` randomizes the reads from and writes to the columns cache: the repeat read hits only with both.
SET use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
SET max_threads = 1, max_block_size = 8192, preferred_block_size_bytes = 0;
-- `clickhouse-test` randomizes the prefetched read pool. With it, on a remote disk, a block of the read of the whole
-- table below ended inside a stripe, and the read wrote two runs of 32768 rows for that stripe instead of one run.
SET allow_prefetched_read_pool_for_remote_filesystem = 0, allow_prefetched_read_pool_for_local_filesystem = 0;
-- The index selects the ranges before the read, one granule each.
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;
-- `enable_parallel_replicas = 0`: with parallel replicas another replica may do the reads,
-- and their `ProfileEvents` never reach the `query_log` rows checked below.
SET enable_parallel_replicas = 0;

-- The tests that ran before may have lowered the admission probability of the cache; dropping the cache resets it.
SYSTEM DROP COLUMNS CACHE;

SELECT 'without the cache', count(), sum(cityHash64(s)) FROM t_columns_cache_runs WHERE skip = 0 SETTINGS use_columns_cache = 0;
SELECT 'first', count(), sum(cityHash64(s)) FROM t_columns_cache_runs WHERE skip = 0 SETTINGS log_comment = '06155_runs_first';

-- Twelve runs of one granule each, four in a stripe.
SELECT 'runs', count(), sum(rows), min(rows), max(rows), sum(bytes) > 0
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_runs' AND column = 's';

SELECT 'second', count(), sum(cityHash64(s)) FROM t_columns_cache_runs WHERE skip = 0 SETTINGS log_comment = '06155_runs_second';

-- The other granules are added to the entries of their stripes, as they were read: one more run per granule.
SELECT 'without the cache', count(), sum(cityHash64(s)) FROM t_columns_cache_runs WHERE skip = 1 SETTINGS use_columns_cache = 0;
SELECT 'other granules', count(), sum(cityHash64(s)) FROM t_columns_cache_runs WHERE skip = 1 SETTINGS log_comment = '06155_runs_other';

SELECT 'all runs', count(), sum(rows), min(rows), max(rows)
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_runs' AND column = 's';

-- A read of a whole stripe in one block finds all its granules in the cache, and writes them back as one run.
SELECT 'without the cache', count(), sum(cityHash64(s)) FROM t_columns_cache_runs WHERE NOT ignore(s) SETTINGS use_columns_cache = 0;
SELECT 'all', count(), sum(cityHash64(s)) FROM t_columns_cache_runs WHERE NOT ignore(s) SETTINGS max_block_size = 65536, log_comment = '06155_runs_all';

SELECT 'stripes', count(), sum(rows), min(rows), max(rows)
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_runs' AND column = 's';

SELECT 'all again', count(), sum(cityHash64(s)) FROM t_columns_cache_runs WHERE NOT ignore(s) SETTINGS max_block_size = 65536, log_comment = '06155_runs_all_again';
SELECT 'granules', count(), sum(cityHash64(s)) FROM t_columns_cache_runs WHERE skip = 0 SETTINGS log_comment = '06155_runs_granules';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ColumnsCacheHits'] > 0, ProfileEvents['ColumnsCacheMisses'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06155_runs_%'
ORDER BY event_time_microseconds;

DROP TABLE t_columns_cache_runs;

-- The bookkeeping of the runs is memory of the entry, and is counted in its size. Here a granule is one row of an
-- empty tuple, which takes no memory by itself: a stripe of 256 granules has 128 runs of one granule.
DROP TABLE IF EXISTS t_columns_cache_runs_small;
CREATE TABLE t_columns_cache_runs_small (k UInt64, skip UInt8, e Tuple(), INDEX idx_skip skip TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_columns_cache_runs_small SELECT number, number % 2, tuple() FROM numbers(512);
OPTIMIZE TABLE t_columns_cache_runs_small FINAL;

SELECT 'small', count() FROM t_columns_cache_runs_small WHERE skip = 0 AND NOT ignore(e) SETTINGS max_block_size = 1;

SELECT 'small runs', count(), sum(rows), sum(bytes) >= count() * 32
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_runs_small' AND column = 'e';

DROP TABLE t_columns_cache_runs_small;
