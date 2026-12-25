-- Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-replicated-database, no-fasttest
-- Tag no-parallel: drops the columns cache.
-- Tag no-fasttest: Depends on Parquet

-- A path of a `JSON` column is a dynamic subcolumn: it is not among the subcolumns of the type of the column,
-- and is resolved against the serialization of the column in the part. The reader of `Parquet` parts reads and
-- caches the whole column for it, so the columns cache write estimate must charge the whole column.

SET allow_experimental_parquet_parts = 1;
-- Read the columns instead of computing `sum` from the column statistics.
SET use_statistics_for_sum_avg_aggregation = 0;
SET max_threads = 1;
SET enable_parallel_replicas = 0;
SET use_indexes_refiner_in_read_pools = 0;

DROP TABLE IF EXISTS t_parquet_cc_json_path;

CREATE TABLE t_parquet_cc_json_path (id UInt64, json JSON, d Dynamic)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1;

INSERT INTO t_parquet_cc_json_path
SELECT number, concat('{"a" : ', toString(number), ', "b" : "', repeat('x', 1024), '"}'), repeat('y', 1024)
FROM numbers(1000);

SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_cc_json_path' AND active;

-- The estimate budget is far above the size of the values of the path `a` and of `id`, but far below the size of `json`.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(json.a.:Int64) FROM t_parquet_cc_json_path
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 100000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'path with a type', count() FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_json_path';

SYSTEM DROP COLUMNS CACHE;
SELECT count() FROM t_parquet_cc_json_path WHERE json.a IS NOT NULL
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 100000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'path', count() FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_json_path';

-- The same for a subcolumn of `Dynamic`.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(length(d.String)) FROM t_parquet_cc_json_path
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 100000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'subcolumn of Dynamic', count() FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_json_path';

-- A small column under the same budget is written to the cache.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(id) FROM t_parquet_cc_json_path
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 100000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'small column', count() > 0 FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_json_path';

-- Without the estimate budget the query that reads a path writes the whole column to the cache.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(json.a.:Int64) FROM t_parquet_cc_json_path SETTINGS use_columns_cache = 1;
SELECT 'path without budget', column, count() > 0 FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_parquet_cc_json_path' GROUP BY column ORDER BY column;

DROP TABLE t_parquet_cc_json_path;
