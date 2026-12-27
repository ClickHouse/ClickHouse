-- Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-replicated-database

-- The columns cache write estimate is made in uncompressed bytes - the amount the cache is charged
-- for when the data lands in it - and the whole query is charged for it before anything is read.
-- So a query whose data cannot stay in the cache writes nothing at all: neither when its compressed
-- size is a small fraction of the uncompressed one, nor when it consists of many read tasks.

SET max_threads = 4;
SET merge_tree_min_rows_for_concurrent_read = 8192;
SET merge_tree_min_bytes_for_concurrent_read = 1;

DROP TABLE IF EXISTS t_cc_estimate_uncompressed;

CREATE TABLE t_cc_estimate_uncompressed (k UInt64 CODEC(Delta, LZ4), payload String, repeated String)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 8192, string_serialization_version = 'adaptive',
         auto_statistics_types = 'basic', materialize_statistics_on_insert = 1;

-- Both columns take 100 bytes per row in the cache. Only `payload` stores every row separately.
INSERT INTO t_cc_estimate_uncompressed SELECT number, leftPad(toString(number), 100, 'a'), repeat('b', 100) FROM numbers(200000);

SELECT sum(data_compressed_bytes) < 2000000, sum(data_uncompressed_bytes) > 20000000
FROM system.parts WHERE database = currentDatabase() AND table = 't_cc_estimate_uncompressed' AND active;

SYSTEM DROP COLUMNS CACHE;

-- A budget far above the compressed size but below the uncompressed one: nothing is written.
SELECT max(payload) != '' FROM t_cc_estimate_uncompressed
SETTINGS use_columns_cache = 1, enable_writes_to_columns_cache = 1, enable_reads_from_columns_cache = 1,
    columns_cache_max_estimated_bytes_to_write_to_cache = 10000000;

SELECT max(repeated) != '' FROM t_cc_estimate_uncompressed
SETTINGS use_columns_cache = 1, enable_writes_to_columns_cache = 1, enable_reads_from_columns_cache = 1,
    columns_cache_max_estimated_bytes_to_write_to_cache = 10000000;

SELECT count() FROM system.columns_cache WHERE database = currentDatabase();

SYSTEM DROP COLUMNS CACHE;

-- A budget above the uncompressed size: the data is cached.
SELECT max(payload) != '' FROM t_cc_estimate_uncompressed
SETTINGS use_columns_cache = 1, enable_writes_to_columns_cache = 1, enable_reads_from_columns_cache = 1,
    columns_cache_max_estimated_bytes_to_write_to_cache = 100000000;

SELECT count() > 0 FROM system.columns_cache WHERE database = currentDatabase();

DROP TABLE t_cc_estimate_uncompressed;

-- The non-null rows take 600 KB. The offsets for the null rows and the null map bring the decoded
-- column to 1.1 MB, even though the entire compact part is smaller than the 800 KB budget.
CREATE TABLE t_cc_estimate_uncompressed (s Nullable(String))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000000, ratio_of_defaults_for_sparse_serialization = 1,
         serialization_info_version = 'with_types', string_serialization_version = 'adaptive',
         propagate_types_serialization_versions_to_nested_types = 1, auto_statistics_types = 'basic';
INSERT INTO t_cc_estimate_uncompressed SELECT if(number % 2, 'abcd', NULL) FROM numbers(100000);

SYSTEM DROP COLUMNS CACHE;
SELECT max(s) FROM t_cc_estimate_uncompressed
SETTINGS use_columns_cache = 1, enable_writes_to_columns_cache = 1, enable_reads_from_columns_cache = 1,
    columns_cache_max_estimated_bytes_to_write_to_cache = 800000;

SELECT count() FROM system.columns_cache WHERE database = currentDatabase();
DROP TABLE t_cc_estimate_uncompressed;
