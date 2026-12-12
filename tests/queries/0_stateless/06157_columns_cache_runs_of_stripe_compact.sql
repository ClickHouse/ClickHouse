-- Tags: no-parallel
-- no-parallel: the repeat read must find what the first read wrote to the columns cache, which is server-wide.
-- `SYSTEM DROP COLUMNS CACHE` drops the entries of every test, and the tests that fill the cache at the same time
-- lower its admission probability, so that the first read may write nothing to it.

-- The same as `06155_columns_cache_runs_of_stripe`, for a compact part. Its reader keeps the runs of granules that the
-- ranges of one read leave in a stripe of the columns cache and writes them together when the read leaves the stripe.
-- Every run must reach the cache: the ones of the last stripe of a range, of the last range, and of a stripe that the
-- next range continues.

DROP TABLE IF EXISTS t_columns_cache_runs_compact;
CREATE TABLE t_columns_cache_runs_compact (k UInt64, skip UInt8, s String, INDEX idx_skip skip TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 100000000000, min_rows_for_wide_part = 1000000000;

-- 24 granules, three stripes of the columns cache, and `skip` is 0 in every other granule. The number of rows is a
-- multiple of the granule, and the strings have the same length: a randomized setting of the table can reverse the
-- order of the key. One part, so that the granules begin at the multiples of 8192 whatever the blocks of the insert.
-- A compact part needs the adaptive granularity: a granule of 8192 of these rows is far below `index_granularity_bytes`.
INSERT INTO t_columns_cache_runs_compact SELECT number, intDiv(number, 8192) % 2, leftPad(toString(number), 8, '0') FROM numbers(196608);
OPTIMIZE TABLE t_columns_cache_runs_compact FINAL;

SELECT 'parts', count(), groupUniqArray(part_type) FROM system.parts
WHERE database = currentDatabase() AND table = 't_columns_cache_runs_compact' AND active;

-- `clickhouse-test` randomizes the reads from and writes to the columns cache: the repeat read hits only with both.
SET use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
SET max_threads = 1, max_block_size = 8192, preferred_block_size_bytes = 0;
-- The index selects the ranges before the read, one granule each.
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;
-- `enable_parallel_replicas = 0`: with parallel replicas another replica may do the reads,
-- and their `ProfileEvents` never reach the `query_log` rows checked below.
SET enable_parallel_replicas = 0;

-- The tests that ran before may have lowered the admission probability of the cache; dropping the cache resets it.
SYSTEM DROP COLUMNS CACHE;

SELECT 'without the cache', count(), sum(cityHash64(s)) FROM t_columns_cache_runs_compact WHERE skip = 0 SETTINGS use_columns_cache = 0;
SELECT 'first', count(), sum(cityHash64(s)) FROM t_columns_cache_runs_compact WHERE skip = 0 SETTINGS log_comment = '06157_runs_first';

-- Twelve runs of one granule each, four in a stripe.
SELECT 'runs', count(), sum(rows), min(rows), max(rows), sum(bytes) > 0
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_runs_compact' AND column = 's';

SELECT 'second', count(), sum(cityHash64(s)) FROM t_columns_cache_runs_compact WHERE skip = 0 SETTINGS log_comment = '06157_runs_second';

-- The other granules are added to the entries of their stripes, as they were read: one more run per granule.
SELECT 'without the cache', count(), sum(cityHash64(s)) FROM t_columns_cache_runs_compact WHERE skip = 1 SETTINGS use_columns_cache = 0;
SELECT 'other granules', count(), sum(cityHash64(s)) FROM t_columns_cache_runs_compact WHERE skip = 1 SETTINGS log_comment = '06157_runs_other';

SELECT 'all runs', count(), sum(rows), min(rows), max(rows)
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_runs_compact' AND column = 's';

-- Every granule is in the cache now: a read of everything misses nothing.
SELECT 'without the cache', count(), sum(cityHash64(s)) FROM t_columns_cache_runs_compact WHERE NOT ignore(s) SETTINGS use_columns_cache = 0;
SELECT 'all', count(), sum(cityHash64(s)) FROM t_columns_cache_runs_compact WHERE NOT ignore(s) SETTINGS log_comment = '06157_runs_all';
SELECT 'granules', count(), sum(cityHash64(s)) FROM t_columns_cache_runs_compact WHERE skip = 0 SETTINGS log_comment = '06157_runs_granules';

SELECT 'rows in the cache', sum(rows)
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_runs_compact' AND column = 's';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ColumnsCacheHits'] > 0, ProfileEvents['ColumnsCacheMisses'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06157_runs_%'
ORDER BY event_time_microseconds;

DROP TABLE t_columns_cache_runs_compact;
