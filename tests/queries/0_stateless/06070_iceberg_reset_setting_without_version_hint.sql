-- Tags: no-fasttest, no-replicated-database
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`
-- `RESET SETTING` must not read the metadata with the setting it resets: there is no `version-hint.text` to read.
-- Related: https://github.com/ClickHouse/ClickHouse/pull/137319

SET allow_insert_into_iceberg = 1;
SET use_iceberg_metadata_files_cache = 0;
SET iceberg_delete_data_on_drop = 0;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06070_iceberg_reset_setting_without_version_hint/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE t (x Int64)
ENGINE = IcebergLocal((SELECT path FROM iceberg_path));
INSERT INTO t VALUES (1);

ALTER TABLE t MODIFY SETTING iceberg_use_version_hint = 1;
ALTER TABLE t RESET SETTING iceberg_use_version_hint;
SELECT * FROM t;

SET iceberg_delete_data_on_drop = 1;
DROP TABLE t SYNC;

-- The same with `PARTITION BY`, whose column names `ALTER` looks up in the metadata.
SET iceberg_delete_data_on_drop = 0;
CREATE TABLE t_partitioned (x Int64)
ENGINE = IcebergLocal((SELECT concat(path, 'partitioned/') FROM iceberg_path))
PARTITION BY x;
INSERT INTO t_partitioned VALUES (2);

ALTER TABLE t_partitioned MODIFY SETTING iceberg_use_version_hint = 1;
ALTER TABLE t_partitioned RESET SETTING iceberg_use_version_hint;
SELECT * FROM t_partitioned;

SET iceberg_delete_data_on_drop = 1;
DROP TABLE t_partitioned SYNC;
DROP TABLE iceberg_path;
