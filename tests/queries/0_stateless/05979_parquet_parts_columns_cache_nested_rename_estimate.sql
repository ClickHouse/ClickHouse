-- Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-replicated-database, no-fasttest
-- Tag no-parallel: drops the columns cache.
-- Tag no-fasttest: Depends on Parquet

-- An element of `Nested` is read as a subcolumn of the `Nested` column, while its pending rename is recorded under
-- the name of the element. With a pending `RENAME COLUMN n.b TO n.z`, the reader of a `Parquet` part reads and caches
-- the column `n.b` stored in the part for `n.z`, so the columns cache write estimate must charge it.

SET allow_experimental_parquet_parts = 1;
SET max_threads = 1;
SET enable_parallel_replicas = 0;
SET use_indexes_refiner_in_read_pools = 0;

DROP TABLE IF EXISTS t_parquet_cc_nested_rename;

CREATE TABLE t_parquet_cc_nested_rename (id UInt64, n Nested(a UInt64, b String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1;

INSERT INTO t_parquet_cc_nested_rename SELECT number, [number], [randomPrintableASCII(1024)] FROM numbers(1000);

SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_cc_nested_rename' AND active;

-- The estimate budget is far above the size of `n.a` and of `id`, but far below the size of `n.b`.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(length(n.b[1])) FROM t_parquet_cc_nested_rename
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 100000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'before rename', count() FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_nested_rename';

-- The rename stays pending, so the part still stores the element as `n.b`.
SYSTEM STOP MERGES t_parquet_cc_nested_rename;
ALTER TABLE t_parquet_cc_nested_rename RENAME COLUMN `n.b` TO `n.z` SETTINGS mutations_sync = 0, alter_sync = 0;

SYSTEM DROP COLUMNS CACHE;
SELECT sum(length(n.z[1])) FROM t_parquet_cc_nested_rename
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 100000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'pending rename', count() FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_nested_rename';

-- The offsets of the renamed element are a subcolumn of it, and the whole element is read for them.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(n.z.size0) FROM t_parquet_cc_nested_rename
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 100000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'pending rename, offsets', count() FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_nested_rename';

-- The element that is not renamed is small, and is written to the cache under the same budget.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(n.a[1]) FROM t_parquet_cc_nested_rename
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 100000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'other element', count() > 0 FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_nested_rename';

-- Without the estimate budget the renamed element is written to the cache.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(length(n.z[1])) FROM t_parquet_cc_nested_rename SETTINGS use_columns_cache = 1;
SELECT 'pending rename without budget', count() > 0 FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_nested_rename';

DROP TABLE t_parquet_cc_nested_rename;
