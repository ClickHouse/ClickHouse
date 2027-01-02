-- Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-replicated-database, no-fasttest
-- Tag no-parallel: drops the columns cache.
-- Tag no-fasttest: Depends on Parquet

-- A row group of a `Parquet` part that uses the columns cache is decoded in whole chunks of 65536 rows, unless a whole
-- chunk would take a large part of the memory the query may use, while fewer rows of it are requested. A read of more
-- rows than a chunk has takes a whole chunk and then a part of the next one, and the same applies to that part:
-- only the requested rows of it are decoded, and the row group is not written to the cache.

SET allow_experimental_parquet_parts = 1;
SET max_threads = 1;
SET enable_parallel_replicas = 0;
SET use_indexes_refiner_in_read_pools = 0;
-- The blocks are read by `max_block_size` rows.
SET preferred_block_size_bytes = 0;
-- The column takes more than the default budget of the estimated writes of a query (half of the columns cache
-- of the tests): here the writes are limited by the memory only.
SET columns_cache_max_estimated_bytes_to_write_to_cache = 1000000000;

DROP TABLE IF EXISTS t_parquet_cc_memory_blocks;

-- One row group of two blocks of 65537 rows: chunks of 65536, 65536 and 2 rows.
CREATE TABLE t_parquet_cc_memory_blocks (id UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000000, parquet_row_group_granularity_bytes = 0;

INSERT INTO t_parquet_cc_memory_blocks SELECT number, repeat('x', 512) FROM numbers(131074)
SETTINGS max_block_size = 1000000, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0;

SELECT part_type, marks FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_cc_memory_blocks' AND active;

-- A chunk of `s` takes 32 MiB, which is more than a quarter of the memory limit. The first block takes the whole
-- first chunk and one row of the second one.
SYSTEM DROP COLUMNS CACHE;
SELECT count(), sum(length(s)) FROM t_parquet_cc_memory_blocks
SETTINGS use_columns_cache = 1, max_block_size = 65537, max_memory_usage = 124000000;
SELECT 'limited', count() FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_memory_blocks';

-- Without the memory limit, the whole chunks are decoded and written to the cache.
SELECT count(), sum(length(s)) FROM t_parquet_cc_memory_blocks
SETTINGS use_columns_cache = 1, max_block_size = 65537;
SELECT 'unlimited', column, count(), sum(rows) FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_parquet_cc_memory_blocks' GROUP BY column ORDER BY column;

DROP TABLE t_parquet_cc_memory_blocks;
