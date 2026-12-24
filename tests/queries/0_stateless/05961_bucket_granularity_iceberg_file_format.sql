-- Tags: no-fasttest, no-replicated-database
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`
-- Requires `IcebergLocal` (USE_AVRO).

-- An Iceberg table can hold files of different formats. `bucket` granularity splits each file with the splitter of its own
-- format, as the reader reads it: an `ORC` file has no splitter and stays one task, instead of being split as `Parquet`.

SET allow_nondeterministic_engine_arguments = 1;
SET allow_insert_into_iceberg = 1;
SET async_insert = 0;

-- Resolve relative user-files paths against the server's data directory.
CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/05961_bucket_granularity_iceberg_file_format/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE t_orc (id Int64) ENGINE = IcebergLocal((SELECT path FROM iceberg_path), 'ORC');
INSERT INTO t_orc VALUES (7);
INSERT INTO TABLE FUNCTION icebergLocal((SELECT path FROM iceberg_path), 'Parquet', 'id Int64') VALUES (5);

-- The table holds an `ORC` and a `Parquet` file.
SELECT DISTINCT splitByChar('.', _path)[-1] AS extension FROM icebergLocal((SELECT path FROM iceberg_path)) ORDER BY extension;

SELECT sum(id), count() FROM icebergLocalCluster('test_shard_localhost', (SELECT path FROM iceberg_path))
SETTINGS cluster_table_function_split_granularity = 'bucket', cluster_table_function_split_by_split_offsets = 0, cluster_table_function_buckets_batch_size = 0;

-- The same with the split offsets from the manifest. The `Iceberg` writer of ClickHouse records split offsets only for the
-- `Parquet` file, so this does not cover an `ORC` file with several stripe offsets: such a file has no splitter and stays one
-- task before the split offsets are read, which a table written by another engine would need to show.
SELECT sum(id), count() FROM icebergLocalCluster('test_shard_localhost', (SELECT path FROM iceberg_path))
SETTINGS cluster_table_function_split_granularity = 'bucket', cluster_table_function_split_by_split_offsets = 1, cluster_table_function_buckets_batch_size = 0;

DROP TABLE t_orc;
