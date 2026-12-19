-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- The row groups of a data part in Parquet format do not exceed `parquet_row_group_granularity_rows`, and they are
-- sized by `parquet_row_group_granularity_bytes` for the rows of the average size. Only the last row group of a part
-- can be smaller: the rows that do not fill a row group wait for the next blocks, they are not attached to
-- the previous row group.

SET allow_experimental_parquet_parts = 1;

DROP TABLE IF EXISTS t_parquet_rg_rows;
DROP TABLE IF EXISTS t_parquet_rg_bytes;
DROP TABLE IF EXISTS t_parquet_rg_merge;
DROP TABLE IF EXISTS t_parquet_rg_mutation;
DROP TABLE IF EXISTS t_parquet_rg_dictionary;
DROP TABLE IF EXISTS t_parquet_rg_dictionary_merge;
DROP TABLE IF EXISTS t_parquet_rg_dictionary_src;
DROP TABLE IF EXISTS t_parquet_rg_dictionary_dst;
DROP TABLE IF EXISTS t_parquet_rg_binary;
DROP TABLE IF EXISTS t_parquet_rg_memory_src;
DROP TABLE IF EXISTS t_parquet_rg_memory_dst;

SELECT 'rows';

CREATE TABLE t_parquet_rg_rows (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 3, parquet_row_group_granularity_bytes = 0;

INSERT INTO t_parquet_rg_rows SELECT number FROM numbers(7);

SELECT groupArray(rows_in_granule) FROM (SELECT rows_in_granule FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_rows) ORDER BY mark_number);

SELECT 'bytes';

-- Three values of `UInt64` fit into 24 bytes, if the part has no other columns.
CREATE TABLE t_parquet_rg_bytes (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 24;

INSERT INTO t_parquet_rg_bytes SELECT number FROM numbers(7);

SELECT max(rows_in_granule) <= 3, sum(rows_in_granule) FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_bytes);

SELECT 'merge';

-- A merge writes the rows in blocks of two rows, and a row group takes the rows of several blocks.
CREATE TABLE t_parquet_rg_merge (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 3, parquet_row_group_granularity_bytes = 0, merge_max_block_size = 2;

INSERT INTO t_parquet_rg_merge SELECT number FROM numbers(4);
INSERT INTO t_parquet_rg_merge SELECT number + 4 FROM numbers(7);
OPTIMIZE TABLE t_parquet_rg_merge FINAL;

SELECT part_type, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rg_merge' AND active;
SELECT groupArray(rows_in_granule) FROM (SELECT rows_in_granule FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_merge) ORDER BY mark_number);
SELECT count(), sum(id) FROM t_parquet_rg_merge;

SELECT 'mutation';

-- A mutation rewrites the part, and the row groups are sized by the new values.
CREATE TABLE t_parquet_rg_mutation (id UInt64, s String) ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 65536;

INSERT INTO t_parquet_rg_mutation SELECT number, 'x' FROM numbers(1000);

SELECT max(rows_in_granule) FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_mutation);

ALTER TABLE t_parquet_rg_mutation UPDATE s = repeat('x', 1024) WHERE id >= 0 SETTINGS mutations_sync = 1;

SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rg_mutation' AND active;
SELECT max(rows_in_granule) < 100, sum(rows_in_granule) FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_mutation);
SELECT count(), sum(length(s)) FROM t_parquet_rg_mutation;

SELECT 'dictionary';

-- A `LowCardinality` column is written to the file as the full values of its rows (the encoder of Parquet makes
-- the dictionary of a row group from them), so every row is counted with its value, however many rows have the same
-- one: two rows with a value of 300 KB do not fit into 512 KiB, whether the values are the same or not.
CREATE TABLE t_parquet_rg_dictionary (x LowCardinality(String)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000000, parquet_row_group_granularity_bytes = 524288;

INSERT INTO t_parquet_rg_dictionary SELECT if(number < 2, repeat('a', 300000), repeat('b', 300000)) FROM numbers(4);

SELECT groupArray(rows_in_granule) FROM (SELECT rows_in_granule FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_dictionary) ORDER BY mark_number);

-- While the rows with small values share a row group.
INSERT INTO t_parquet_rg_dictionary SELECT repeat('c', 300) FROM numbers(1000);

SELECT max(rows_in_granule), sum(rows_in_granule) FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_dictionary) WHERE part_name LIKE 'all_2_2_%';

-- The same when the values come in different blocks.
CREATE TABLE t_parquet_rg_dictionary_merge (id UInt64, x LowCardinality(String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000000, parquet_row_group_granularity_bytes = 524288, merge_max_block_size = 2;

INSERT INTO t_parquet_rg_dictionary_merge SELECT number, repeat('a', 300000) FROM numbers(2);
INSERT INTO t_parquet_rg_dictionary_merge SELECT number + 2, repeat('b', 300000) FROM numbers(2);
OPTIMIZE TABLE t_parquet_rg_dictionary_merge FINAL;

SELECT part_type, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rg_dictionary_merge' AND active;
SELECT groupArray(rows_in_granule) FROM (SELECT rows_in_granule FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_dictionary_merge) ORDER BY mark_number);
SELECT count(), sum(length(x)) FROM t_parquet_rg_dictionary_merge;

-- The full values of the rows of a row group are in memory while it is written. Here all the rows have the same
-- value of 256 KiB from a shared dictionary, and a row group takes as many of them as fit into the limit for bytes,
-- not all the 512 rows, whose 128 MiB of the full values do not fit into the memory limit of the query.
-- The written part itself takes about 17 MB (with the bounds of the strings in the statistics of every row group),
-- and it can be buffered in memory while it is written (a packed part), so the limit leaves room for it.
-- The table is on the local disk: a write to object storage buffers up to 32 MiB of an upload part in memory.
CREATE TABLE t_parquet_rg_dictionary_src (id UInt64, v LowCardinality(String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_parquet_rg_dictionary_src SELECT number, toLowCardinality(materialize(repeat('x', 262144))) FROM numbers(512);

CREATE TABLE t_parquet_rg_dictionary_dst (id UInt64, v LowCardinality(String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000000, parquet_row_group_granularity_bytes = 524288,
    min_bytes_for_full_part_storage = 0, storage_policy = 'default';

-- The statistics of a column of strings are calculated from the full values of all the rows of a block, in any part format.
INSERT INTO t_parquet_rg_dictionary_dst SELECT * FROM t_parquet_rg_dictionary_src
SETTINGS max_threads = 1, max_insert_threads = 1, max_memory_usage = 60000000, materialize_statistics_on_insert = 0;

SELECT part_type, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rg_dictionary_dst' AND active;
SELECT max(rows_in_granule) FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_dictionary_dst);
SELECT count(), sum(length(v)) FROM t_parquet_rg_dictionary_dst;

SELECT 'binary';

-- The values of a column that is stored in the binary format are counted as they are serialized,
-- and a serialized value of `JSON` has the names of the paths.
CREATE TABLE t_parquet_rg_binary (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 100000, parquet_row_group_granularity_bytes = 65536;

INSERT INTO t_parquet_rg_binary
SELECT number, concat('{"a_long_name_of_the_path_', toString(number % 10), '" : ', toString(number), '}') FROM numbers(10000);

-- The row groups without the last one are as large as the limit allows.
SELECT part_type, rows, marks > 2, data_uncompressed_bytes / (marks - 1) <= 65536, data_uncompressed_bytes / (marks - 2) > 60000
FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rg_binary' AND active;
SELECT count(), sum(id) FROM t_parquet_rg_binary;

SELECT 'memory';

-- The size of the values for the limit for bytes is calculated without the full values of all the rows of a block
-- in memory at once: here every row has the same value of 256 KiB from the shared dictionary, and the 64 MiB
-- of the full values of the block do not fit into the memory limit of the query.
-- The table is on the local disk: a write to object storage buffers up to 32 MiB of an upload part in memory.
CREATE TABLE t_parquet_rg_memory_src (id UInt64, v Tuple(s LowCardinality(String), f BFloat16))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_parquet_rg_memory_src SELECT number, tuple(toLowCardinality(materialize(repeat('x', 262144))), toBFloat16(0)) FROM numbers(256);

CREATE TABLE t_parquet_rg_memory_dst (id UInt64, v Tuple(s LowCardinality(String), f BFloat16))
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 524288,
    min_bytes_for_full_part_storage = 0, storage_policy = 'default';

INSERT INTO t_parquet_rg_memory_dst SELECT * FROM t_parquet_rg_memory_src
SETTINGS max_threads = 1, max_insert_threads = 1, max_memory_usage = 30000000;

SELECT part_type, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rg_memory_dst' AND active;
SELECT max(rows_in_granule) FROM mergeTreeIndex(currentDatabase(), t_parquet_rg_memory_dst);
SELECT count(), sum(length(v.s)) FROM t_parquet_rg_memory_dst;

DROP TABLE t_parquet_rg_rows;
DROP TABLE t_parquet_rg_bytes;
DROP TABLE t_parquet_rg_merge;
DROP TABLE t_parquet_rg_mutation;
DROP TABLE t_parquet_rg_dictionary;
DROP TABLE t_parquet_rg_dictionary_merge;
DROP TABLE t_parquet_rg_dictionary_src;
DROP TABLE t_parquet_rg_dictionary_dst;
DROP TABLE t_parquet_rg_binary;
DROP TABLE t_parquet_rg_memory_src;
DROP TABLE t_parquet_rg_memory_dst;
