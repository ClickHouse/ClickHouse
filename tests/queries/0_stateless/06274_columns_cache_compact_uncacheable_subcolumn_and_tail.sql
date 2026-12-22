-- Tags: no-parallel
-- Tag no-parallel: the columns cache is server-wide. `SYSTEM CLEAR COLUMNS CACHE` below (the same
-- command as `SYSTEM DROP COLUMNS CACHE`) resets its admission probability, and a test running at
-- the same time would clear the entries of this one.
-- The columns cache while a reader of a compact part works through the granules of a block.
-- Expected behaviour: `use_columns_cache`, `enable_reads_from_columns_cache` and
-- `enable_writes_to_columns_cache` in `src/Core/Settings.cpp` - "The cache is keyed by table UUID,
-- data part name, column name, and a stripe of consecutive granules of about 65536 rows", "a
-- granule enters the cache only after it has been read from its first row to its last, a read is
-- served from the cache granule by granule, and ranges written by different reads are merged".
-- Two cases that a compact part shows and a wide one does not, because one reader there reads one
-- column while a compact reader walks all the columns of every granule:
--   * the distinct-paths subcolumn of a `JSON` column is read from the part and never cached,
--     while the other columns of the same reader are cacheable;
--   * a block whose last granules are already entries: the run of granules copied for the cache
--     ends before the end of the block, and what it writes is added to the entry of its stripe as
--     another run, next to the run that is already there (`ColumnsCacheEntry::pieces`).

SET max_threads = 1;
SET max_block_size = 65505;
SET optimize_move_to_prewhere = 0;
SET use_query_condition_cache = 0;
SET optimize_functions_to_subcolumns = 1;
SET log_queries = 1;
-- `force_primary_key_reverse_order = 0`: with the order of the tables below reversed, the rows the
-- predicates select are the first granules of the part rather than the last ones.
SET force_primary_key_reverse_order = 0;
-- `max_insert_threads = 1`: one part, so that the row numbers below are the row numbers of the table.
SET max_insert_threads = 1;
-- `enable_parallel_replicas = 0`: with parallel replicas another replica may do the reads, and
-- its `ProfileEvents` never reach the `query_log` row read at the end.
SET enable_parallel_replicas = 0;

-- The tests that ran before may have lowered the admission probability of the cache
-- (`ColumnsCache::shouldAdmit`, which is server-wide and survives a `DROP TABLE`); clearing the
-- cache resets it to 1 and takes out every entry that could still be evicted while this test runs.
SYSTEM CLEAR COLUMNS CACHE;

DROP TABLE IF EXISTS t_cc_subcolumn;
DROP TABLE IF EXISTS t_cc_tail;

CREATE TABLE t_cc_subcolumn (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 10, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 1073741824,
    min_rows_for_wide_part = 1073741824, ratio_of_defaults_for_sparse_serialization = 1.0;

INSERT INTO t_cc_subcolumn SELECT number, format('{{"a":{0},"b{1}":"x"}}', number, number % 3) FROM numbers(50);

-- `distinctJSONPaths` is rewritten to read the distinct-paths subcolumn of `j`. That subcolumn is
-- not a function of the rows it is read for, so the reader takes it from the part and nothing of
-- it enters the cache: the result is the one the cache-less read gives, and the cache stays empty.
SELECT 'distinct paths', distinctJSONPaths(j) FROM t_cc_subcolumn SETTINGS use_columns_cache = 0;
SELECT 'distinct paths', distinctJSONPaths(j) FROM t_cc_subcolumn
    SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
SELECT 'cached entries of t_cc_subcolumn', count() FROM system.columns_cache
    WHERE database = currentDatabase() AND table = 't_cc_subcolumn';

CREATE TABLE t_cc_tail (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 10, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 1073741824,
    min_rows_for_wide_part = 1073741824, ratio_of_defaults_for_sparse_serialization = 1.0;

INSERT INTO t_cc_tail SELECT number, number * 2 FROM numbers(100);

SELECT 'parts of t_cc_tail', count() FROM system.parts
    WHERE database = currentDatabase() AND table = 't_cc_tail' AND active;

-- Both reads below carry a predicate on purpose: an aggregate over the whole table without one is
-- answered from `_statistics_projection` and reads no granule at all.
-- The primary key leaves the granules at the end of the part to read, and both columns the read
-- takes from the part are whole granules there, so both become entries of exactly those rows.
SELECT 'tail', sum(v) FROM t_cc_tail WHERE id >= 90
    SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
SELECT 'cached after tail', column, row_begin, row_end FROM system.columns_cache
    WHERE database = currentDatabase() AND table = 't_cc_tail' ORDER BY column, row_begin;

-- A wider range in one block: the granules the entries above do not cover are read from the part
-- and copied for the cache, the granules at the end of the block are served from those entries, so
-- the copied run ends before the end of the block. What it writes is put into the entry of the
-- stripe without copying the rows that are already there: `system.columns_cache` shows a row per
-- run, so the entry now has the run of the wider read and the run of the tail.
SELECT 'wider', sum(v), count() FROM t_cc_tail WHERE id >= 51
    SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1,
        log_comment = '06274_wider';
SELECT 'wider', sum(v), count() FROM t_cc_tail WHERE id >= 51 SETTINGS use_columns_cache = 0;
SELECT 'cached after wider', column, row_begin, row_end FROM system.columns_cache
    WHERE database = currentDatabase() AND table = 't_cc_tail' ORDER BY column, row_begin;

-- Equal results alone would stay green if the wider read had gone to the part for every granule,
-- so assert the split: of its two columns, two granules each are served and three each are read.
SYSTEM FLUSH LOGS query_log;

SELECT 'hits and misses', ProfileEvents['ColumnsCacheHits'], ProfileEvents['ColumnsCacheMisses']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06274_wider';

DROP TABLE t_cc_tail;
DROP TABLE t_cc_subcolumn;
