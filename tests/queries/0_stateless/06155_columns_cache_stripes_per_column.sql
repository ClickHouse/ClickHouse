-- Tags: no-parallel
-- no-parallel: the repeat reads must find what the first reads wrote to the columns cache, which is server-wide.
-- `SYSTEM DROP COLUMNS CACHE` drops the entries of every test, and the tests that fill the cache at the same time
-- lower its admission probability, so that the first read may write nothing to it.

-- The columns cache keeps a column of a part in stripes of about 65536 rows, and a column of long values in shorter
-- ones, so that an entry stays within about 16 MiB. The stripes of a column do not depend on what it is read with:
-- a narrow column read together with a wide one is written with the stripes it has when it is read alone, although
-- the blocks of such a read end at the shorter stripes of the wide column.

DROP TABLE IF EXISTS t_columns_cache_stripes;
CREATE TABLE t_columns_cache_stripes (k UInt64, n UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
-- Strings of the same length: a randomized setting of the table can reverse the order of the key.
-- 13 granules. A stripe of the part is 8 granules, which is 25 MiB of `s`: its stripes are 4 granules.
INSERT INTO t_columns_cache_stripes SELECT number, number * 3, leftPad(toString(number), 400, 'x') FROM numbers(100000);
OPTIMIZE TABLE t_columns_cache_stripes FINAL;
SELECT 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_columns_cache_stripes' AND active;

-- `clickhouse-test` randomizes the reads from and writes to the columns cache: the repeat read hits only with both.
SET use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
-- One thread reads the granules in order, so that the entries do not depend on how the part is divided among threads.
SET max_threads = 1;
-- `enable_parallel_replicas = 0`: with parallel replicas another replica may do the reads,
-- and their `ProfileEvents` never reach the `query_log` rows checked below.
SET enable_parallel_replicas = 0;
-- Reading `length(s)` from the subcolumn `s.size` would not read `s`.
SET optimize_functions_to_subcolumns = 0;

-- The tests that ran before may have lowered the admission probability of the cache; dropping the cache resets it.
SYSTEM DROP COLUMNS CACHE;

SELECT 'without the cache', sum(cityHash64(s)), sum(n) FROM t_columns_cache_stripes SETTINGS use_columns_cache = 0;

-- Each column alone. `NOT ignore(n)`: a sum of the whole column is taken from the statistics of the part.
SELECT 'wide', sum(cityHash64(s)) FROM t_columns_cache_stripes SETTINGS log_comment = 'cc_stripes_wide_first';
SELECT 'narrow', sum(n) FROM t_columns_cache_stripes WHERE NOT ignore(n) SETTINGS log_comment = 'cc_stripes_narrow_first';
SELECT 'wide', sum(cityHash64(s)) FROM t_columns_cache_stripes SETTINGS log_comment = 'cc_stripes_wide_second';
SELECT 'narrow', sum(n) FROM t_columns_cache_stripes WHERE NOT ignore(n) SETTINGS log_comment = 'cc_stripes_narrow_second';

SELECT 'entries read alone', column, count(), max(rows), sum(rows)
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_stripes'
GROUP BY column ORDER BY column;

-- Both columns in one read find the entries of both.
SELECT 'together', sum(cityHash64(s)), sum(n) FROM t_columns_cache_stripes SETTINGS log_comment = 'cc_stripes_together_cached';

-- Both columns in one read write the same entries.
SYSTEM DROP COLUMNS CACHE;
SELECT 'together', sum(cityHash64(s)), sum(n) FROM t_columns_cache_stripes SETTINGS log_comment = 'cc_stripes_together_first';

SELECT 'entries read together', column, count(), max(rows), sum(rows)
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_stripes'
GROUP BY column ORDER BY column;

SELECT 'together', sum(cityHash64(s)), sum(n) FROM t_columns_cache_stripes SETTINGS log_comment = 'cc_stripes_together_second';
-- And each column alone finds what the read of both wrote.
SELECT 'wide', sum(cityHash64(s)) FROM t_columns_cache_stripes SETTINGS log_comment = 'cc_stripes_wide_third';
SELECT 'narrow', sum(n) FROM t_columns_cache_stripes WHERE NOT ignore(n) SETTINGS log_comment = 'cc_stripes_narrow_third';

-- The narrow column in `PREWHERE`, in a reader of its own, and the wide column for the rows that pass.
SYSTEM DROP COLUMNS CACHE;
SELECT 'prewhere without the cache', count(), sum(cityHash64(s)) FROM t_columns_cache_stripes PREWHERE n % 2 = 0 SETTINGS use_columns_cache = 0;
SELECT 'prewhere', count(), sum(cityHash64(s)) FROM t_columns_cache_stripes PREWHERE n % 2 = 0;
SELECT 'prewhere', count(), sum(cityHash64(s)) FROM t_columns_cache_stripes PREWHERE n % 2 = 0;
SELECT 'together after prewhere', sum(cityHash64(s)), sum(n) FROM t_columns_cache_stripes;

-- A read that the cache neither serves nor keeps gets the blocks it asked for. With stripes of a few granules, as
-- those of `s`, the end of a stripe is always near, and a block that grew to end there would be up to twice as large.
SYSTEM DROP COLUMNS CACHE;
SELECT 'blocks without writes', max(blockSize()) <= 8192, sum(cityHash64(s)) FROM t_columns_cache_stripes
SETTINGS enable_writes_to_columns_cache = 0, max_block_size = 8192, preferred_block_size_bytes = 0;
-- A stripe that the cache keeps is read whole, in one block that shares its columns with the cache.
SELECT 'blocks with writes', max(blockSize()), sum(cityHash64(s)) FROM t_columns_cache_stripes
SETTINGS max_block_size = 20000, preferred_block_size_bytes = 0;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ColumnsCacheHits'] > 0, ProfileEvents['ColumnsCacheMisses']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'cc\\_stripes\\_%'
ORDER BY event_time_microseconds;

DROP TABLE t_columns_cache_stripes;
