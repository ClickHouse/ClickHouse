-- Tags: no-fasttest, no-replicated-database
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`
-- An `ALTER` of a table with its own `ORDER BY` must succeed after another writer renamed the sorting column.
-- Related: https://github.com/ClickHouse/ClickHouse/pull/137319

SET allow_insert_into_iceberg = 1;
SET allow_experimental_iceberg_compaction = 0;
SET use_iceberg_metadata_files_cache = 0;
SET iceberg_delete_data_on_drop = 0;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06038_iceberg_alter_after_external_sort_column_rename/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE writer (k Int64)
ENGINE = IcebergLocal((SELECT path FROM iceberg_path)) ORDER BY k;
INSERT INTO writer VALUES (1);

CREATE TABLE stale
ENGINE = IcebergLocal((SELECT path FROM iceberg_path)) ORDER BY k;

ALTER TABLE writer RENAME COLUMN k TO renamed;
SELECT * FROM stale FORMAT Null;

ALTER TABLE stale ADD COLUMN z Nullable(Int64);
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'stale' ORDER BY position;
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 'stale';
SELECT * FROM stale;

DROP TABLE stale SYNC;
SET iceberg_delete_data_on_drop = 1;
DROP TABLE writer SYNC;
DROP TABLE iceberg_path;
