-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: requires `IcebergLocal` (USE_AVRO)
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

SET allow_nondeterministic_engine_arguments = 1;
SET allow_insert_into_iceberg = 1;
SET use_iceberg_metadata_files_cache = 0;
SET iceberg_delete_data_on_drop = 1;
SET async_insert = 0;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06373_iceberg_reset_obsolete_settings/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

-- Simulate a definition kept across an upgrade.
CREATE TABLE t (id Int64)
ENGINE = IcebergLocal((SELECT path FROM iceberg_path), 'Parquet')
SETTINGS iceberg_format_version = 2, iceberg_compaction_max_rows_in_data_file = 1000,
    iceberg_compaction_max_bytes_in_data_file = '1Ti', iceberg_data_file_size_upper_threshold_compaction = '1Ti',
    iceberg_compaction_commit_batch_size = 5;
INSERT INTO t VALUES (1);

ALTER TABLE t MODIFY SETTING iceberg_compaction_max_rows_in_data_file = 2000; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t MODIFY SETTING iceberg_compaction_commit_batch_size = 10; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t RESET SETTING iceberg_compaction_max_rows_in_data_file, iceberg_compaction_max_bytes_in_data_file,
    iceberg_data_file_size_upper_threshold_compaction, iceberg_compaction_commit_batch_size;

SELECT extract(create_table_query, 'SETTINGS .*') FROM system.tables WHERE database = currentDatabase() AND name = 't';
SELECT id FROM t;

DROP TABLE t SYNC;
DROP TABLE iceberg_path;
