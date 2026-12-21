-- Tags: no-random-merge-tree-settings, no-parallel-replicas
-- Tag no-random-merge-tree-settings: a stripe of the columns cache is a number of granules, so the test needs the exact index_granularity it creates the table with.
-- Tag no-parallel-replicas: with another replica doing the read, the reader of this server does not decide the size of the blocks.

-- A read of a wide part may take a whole stripe of the columns cache as one block instead of the block size the
-- query asked for, but only when the reader allows it: the stripe is already in the cache, or the cache would
-- accept it (MergeTreeReaderWide::canReadWholeColumnsCacheStripe). A read that may not write to the cache, and a
-- column that can only come from the part, both forbid it. Whichever way that decision goes, the answer of the
-- query must be the same, which is what this test asserts.
-- Settings: use_columns_cache, enable_reads_from_columns_cache, enable_writes_to_columns_cache, see
-- docs/en/operations/settings/settings.md; the cache is sized by the server setting columns_cache_size, see
-- docs/en/operations/server-configuration-parameters/settings.md.

DROP TABLE IF EXISTS t_whole_stripe;

CREATE TABLE t_whole_stripe (id UInt64, v UInt64, w UInt64, j JSON)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 1000, index_granularity_bytes = 0;

-- One part of 150 granules of 1000 rows. A stripe is about 65536 rows, so 66 granules here, and the second
-- stripe (granules 66 to 131) lies whole inside the single mark range that part is read in.
INSERT INTO t_whole_stripe SELECT number, number, number * 2, '{"a": 1}' FROM numbers(150000)
SETTINGS max_block_size = 1000000, max_insert_block_size = 1000000;
OPTIMIZE TABLE t_whole_stripe FINAL;

-- One granule per block, and a PREWHERE that keeps one row in a thousand: the reader is asked for far fewer rows
-- than a stripe holds, while the estimated number of rows before the filtering stays above half a stripe, which is
-- when taking the whole stripe instead is considered at all.
SET max_threads = 1;
SET max_block_size = 65536;
SET preferred_block_size_bytes = 4096;
SET preferred_max_column_in_block_size_bytes = 0;
SET use_query_condition_cache = 0;
SET enable_parallel_replicas = 0;
SET use_uncompressed_cache = 0;

-- The answer without the cache.
SELECT 'cache off';
SELECT count(), sum(v) FROM t_whole_stripe PREWHERE id % 1000 = 0
SETTINGS use_columns_cache = 0;

-- The subcolumn that holds the paths of a JSON column - the one `distinctJSONPaths` reads - is never served from
-- the columns cache and never written to it, so a read of it keeps the block size it asked for.
SELECT 'json paths subcolumn';
SELECT count(), arraySort(groupUniqArrayArray(j.__special_subcolumn_name_for_distinct_paths_calculation))
FROM t_whole_stripe PREWHERE id % 1000 = 0
SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;

-- Writes only: nothing can be served, but the cache would accept the stripe, so it is read whole and filled.
SELECT 'writes only';
SELECT count(), sum(v) FROM t_whole_stripe PREWHERE id % 1000 = 0
SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 0, enable_writes_to_columns_cache = 1;

-- Reads only, of a column no read has filled yet: nothing is served and nothing may be written, so the reader
-- reads the granules it was asked for.
SELECT 'reads only, column not in the cache';
SELECT count(), sum(w) FROM t_whole_stripe PREWHERE id % 1000 = 0
SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 0;

-- Reads and writes: the stripe filled above is served from the cache, and the block is the whole stripe again.
SELECT 'reads and writes';
SELECT count(), sum(v) FROM t_whole_stripe PREWHERE id % 1000 = 0
SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;

DROP TABLE t_whole_stripe;
