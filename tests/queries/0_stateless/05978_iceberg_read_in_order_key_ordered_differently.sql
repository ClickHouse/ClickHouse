-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: Iceberg needs Avro for its metadata
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

-- Reading in order must not trust a data file's sort order for a key ClickHouse orders differently from Iceberg: https://github.com/ClickHouse/ClickHouse/issues/135664

SET allow_nondeterministic_engine_arguments = 1;
SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, use_iceberg_metadata_files_cache = 0, iceberg_delete_data_on_drop = 0, async_insert = 0;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/05978_iceberg_read_in_order_key_ordered_differently/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

-- A file sorted by `k` and tagged with sort order 1, whose rows are in Iceberg's order of `u` (unsigned big-endian bytes).
CREATE TABLE t_uuid (k Int64, u UUID) ENGINE = IcebergLocal((SELECT path || 'uuid/' FROM iceberg_path), 'Parquet') ORDER BY k;
INSERT INTO t_uuid SETTINGS max_threads = 1, max_insert_threads = 1
    VALUES (2, '00000000-0000-0002-0000-000000000000'), (1, '00000000-0000-0001-ffff-ffffffffffff');
SELECT sort_order_id FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_uuid' AND content = 'DATA';
-- An Int64 key is ordered as in Iceberg: read in order, no sort.
SELECT countIf(explain ILIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT k FROM t_uuid ORDER BY k)
SETTINGS max_threads = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0;

-- Point sort order 1 at `u`: the file is now tagged as sorted by `u`, as Iceberg orders it.
CREATE TEMPORARY TABLE uuid_metadata AS SELECT raw FROM file(currentDatabase() || '/05978_iceberg_read_in_order_key_ordered_differently/uuid/metadata/v2.metadata.json', RawBLOB, 'raw String');
INSERT INTO FUNCTION file(currentDatabase() || '/05978_iceberg_read_in_order_key_ordered_differently/uuid/metadata/v2.metadata.json', RawBLOB, 'raw String')
    SELECT replaceRegexpOne(raw, '"source-id"\\s*:\\s*1([^0-9])', '"source-id": 2\\1') FROM uuid_metadata
    SETTINGS engine_file_truncate_on_insert = 1;
DETACH TABLE t_uuid;
ATTACH TABLE t_uuid;
SELECT JSONExtract(raw, 'sort-orders', 1, 'fields', 1, 'source-id', 'Int64') FROM file(currentDatabase() || '/05978_iceberg_read_in_order_key_ordered_differently/uuid/metadata/v2.metadata.json', RawBLOB, 'raw String');
SELECT countIf(explain ILIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT u FROM t_uuid ORDER BY u)
SETTINGS max_threads = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0;
SELECT groupArray(toString(u)) FROM (SELECT u FROM t_uuid ORDER BY u)
SETTINGS max_threads = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0;

-- A file written before `x` was promoted from `int` to `long`: under `truncate[10]` it is in Iceberg's order over `int`,
-- which wraps -2147483648 - 2 around to the highest key.
CREATE TABLE t_trunc (k Int64, x Int32) ENGINE = IcebergLocal((SELECT path || 'trunc/' FROM iceberg_path), 'Parquet') ORDER BY k;
INSERT INTO t_trunc SETTINGS max_threads = 1, max_insert_threads = 1 VALUES (2, -2147483648), (1, 0);
ALTER TABLE t_trunc MODIFY COLUMN x Nullable(Int64);
CREATE TEMPORARY TABLE trunc_metadata AS SELECT raw FROM file(currentDatabase() || '/05978_iceberg_read_in_order_key_ordered_differently/trunc/metadata/v3.metadata.json', RawBLOB, 'raw String');
INSERT INTO FUNCTION file(currentDatabase() || '/05978_iceberg_read_in_order_key_ordered_differently/trunc/metadata/v3.metadata.json', RawBLOB, 'raw String')
    SELECT replaceOne(replaceRegexpOne(raw, '"source-id"\\s*:\\s*1([^0-9])', '"source-id": 2\\1'), '"identity"', '"truncate[10]"') FROM trunc_metadata
    SETTINGS engine_file_truncate_on_insert = 1;
DETACH TABLE t_trunc;
ATTACH TABLE t_trunc;
SELECT JSONExtract(raw, 'sort-orders', 1, 'fields', 1, 'source-id', 'Int64'), JSONExtractString(raw, 'sort-orders', 1, 'fields', 1, 'transform')
FROM file(currentDatabase() || '/05978_iceberg_read_in_order_key_ordered_differently/trunc/metadata/v3.metadata.json', RawBLOB, 'raw String');
SELECT groupArray(x) FROM (SELECT x FROM t_trunc ORDER BY icebergTruncate(10, x))
SETTINGS max_threads = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0;

-- The snapshot that added the file records the promoted schema, while its manifest records `int`, as after a commit retried
-- following the promotion.
CREATE TEMPORARY TABLE trunc_metadata_2 AS SELECT raw FROM file(currentDatabase() || '/05978_iceberg_read_in_order_key_ordered_differently/trunc/metadata/v3.metadata.json', RawBLOB, 'raw String');
INSERT INTO FUNCTION file(currentDatabase() || '/05978_iceberg_read_in_order_key_ordered_differently/trunc/metadata/v3.metadata.json', RawBLOB, 'raw String')
    SELECT replaceRegexpOne(raw, '"schema-id"\\s*:\\s*0(\\s*,\\s*"sequence-number")', '"schema-id": 1\\1') FROM trunc_metadata_2
    SETTINGS engine_file_truncate_on_insert = 1;
DETACH TABLE t_trunc;
ATTACH TABLE t_trunc;
SELECT JSONExtract(raw, 'snapshots', 1, 'schema-id', 'Int32')
FROM file(currentDatabase() || '/05978_iceberg_read_in_order_key_ordered_differently/trunc/metadata/v3.metadata.json', RawBLOB, 'raw String');
SELECT groupArray(x) FROM (SELECT x FROM t_trunc ORDER BY icebergTruncate(10, x))
SETTINGS max_threads = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0;

DROP TABLE t_uuid;
DROP TABLE t_trunc;
