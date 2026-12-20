-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: Iceberg needs Avro for its metadata
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, use_iceberg_metadata_files_cache = 0, iceberg_delete_data_on_drop = 0, async_insert = 0;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06327_iceberg_v3_delete_partition_tuple/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE w (k Int32, p String) ENGINE = IcebergLocal((SELECT path FROM iceberg_path))
PARTITION BY p SETTINGS iceberg_format_version = 3;
INSERT INTO w VALUES (0, 'x'), (1, 'x'), (2, 'y');
DROP TABLE w SYNC;

-- Add a field to spec 0 in place, leaving the original one-value partition tuples in the manifest.
INSERT INTO FUNCTION file(concat(currentDatabase(), '/06327_iceberg_v3_delete_partition_tuple/metadata/v3.metadata.json'), 'RawBLOB')
SELECT replaceRegexpOne(raw,
    '("partition-specs"\\s*:\\s*\\[\\s*\\{[^[]*"fields"\\s*:\\s*\\[\\s*\\{[^}]*\\})',
    '\\1,{"field-id":1001,"name":"k","source-id":1,"transform":"identity"}')
FROM file(concat(currentDatabase(), '/06327_iceberg_v3_delete_partition_tuple/metadata/v2.metadata.json'), 'RawBLOB', 'raw String');

CREATE TABLE r ENGINE = IcebergLocal((SELECT path FROM iceberg_path));
SELECT k FROM r ORDER BY k;
DELETE FROM r WHERE k = 1; -- { serverError ICEBERG_SPECIFICATION_VIOLATION }
SELECT k FROM r ORDER BY k;

DROP TABLE r SYNC;
DROP TABLE iceberg_path;
