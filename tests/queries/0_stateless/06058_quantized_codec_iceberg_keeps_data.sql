-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: Iceberg needs Avro for its metadata
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, use_iceberg_metadata_files_cache = 0, iceberg_delete_data_on_drop = 0, async_insert = 0, enable_quantized_codec = 1;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06058_quantized_codec_iceberg_keeps_data/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE t_src (id Int64, vec Array(Float32)) ENGINE = IcebergLocal((SELECT path FROM iceberg_path), 'Parquet');
INSERT INTO t_src VALUES (1, [1, 2, 3, 4, 5, 6, 7, 8]), (2, [2, 3, 4, 5, 6, 7, 8, 9]);

-- A refused definition over an existing Iceberg table must keep its data.
SET iceberg_delete_data_on_drop = 1;
CREATE TABLE IF NOT EXISTS t_engine (id Int64, vec Array(Float32) CODEC(Quantized('int8', 8))) ENGINE = IcebergLocal((SELECT path FROM iceberg_path), 'Parquet'); -- { serverError ILLEGAL_COLUMN }
SELECT count() FROM t_src;
CREATE TABLE t_function (id Int64, vec Array(Float32) CODEC(Quantized('int8', 8))) AS icebergLocal((SELECT path FROM iceberg_path), 'Parquet'); -- { serverError ILLEGAL_COLUMN }
SELECT count() FROM t_src;

DROP TABLE t_src SYNC;
DROP TABLE iceberg_path;
