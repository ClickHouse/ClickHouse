-- Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-replicated-database, no-fasttest
-- Tag no-parallel: drops the columns cache.
-- Tag no-fasttest: Depends on Parquet

-- A column that is stored in the binary format in a data part in Parquet format is read, and written to the columns
-- cache, as a column of strings: it has an offset of 8 bytes for every row in addition to the serialized values,
-- which are the size of the column in the part. The columns cache write estimate charges both. And it charges
-- a read of the whole part for the whole column: the final mark of the part, which has no rows, does not take
-- a share of it.

SET allow_experimental_parquet_parts = 1;
-- Read the columns instead of computing `sum` from the column statistics.
SET use_statistics_for_sum_avg_aggregation = 0;
SET max_threads = 1;
SET enable_parallel_replicas = 0;
SET use_indexes_refiner_in_read_pools = 0;

DROP TABLE IF EXISTS t_parquet_cc_binary;

CREATE TABLE t_parquet_cc_binary (id UInt64, x BFloat16)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1;

INSERT INTO t_parquet_cc_binary SELECT number, toBFloat16(number % 100) FROM numbers(10000);

SELECT part_type, rows, marks FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_cc_binary' AND active;

-- The values of `x` take 20000 bytes, and the column of strings with them takes 100000 bytes.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(toFloat64(x)) FROM t_parquet_cc_binary
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 99000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'below the size of the column of strings', count(), sum(rows)
FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_binary';

SYSTEM DROP COLUMNS CACHE;
SELECT sum(toFloat64(x)) FROM t_parquet_cc_binary
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 101000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'above the size of the column of strings', count(), sum(rows), sum(bytes) BETWEEN 100000 AND 110000
FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_binary';

-- A column that is not in the binary format is charged for its size in the part: 80000 bytes for `id`.
SYSTEM DROP COLUMNS CACHE;
SELECT sum(id) FROM t_parquet_cc_binary
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 79000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'below the size of the column', count(), sum(rows)
FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_binary';

SYSTEM DROP COLUMNS CACHE;
SELECT sum(id) FROM t_parquet_cc_binary
SETTINGS use_columns_cache = 1, columns_cache_max_estimated_bytes_to_write_to_cache = 81000, columns_cache_max_bytes_to_write_to_cache = 1000000000;
SELECT 'above the size of the column', count(), sum(rows), sum(bytes) BETWEEN 80000 AND 90000
FROM system.columns_cache WHERE database = currentDatabase() AND table = 't_parquet_cc_binary';

SYSTEM DROP COLUMNS CACHE;
DROP TABLE t_parquet_cc_binary;
