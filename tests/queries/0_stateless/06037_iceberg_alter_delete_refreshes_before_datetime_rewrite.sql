-- Tags: no-fasttest, no-replicated-database
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

-- A mutation on a table whose schema another writer has changed must rewrite its `DateTime` literals
-- against the current column types: `ts` is now `String`, so `'hello'` must not be parsed as a `DateTime64`.

SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, use_iceberg_metadata_files_cache = 0, iceberg_delete_data_on_drop = 0, async_insert = 0;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06037_iceberg_alter_delete_refreshes_before_datetime_rewrite/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE writer (x Int64, ts Nullable(DateTime64(6))) ENGINE = IcebergLocal((SELECT path FROM iceberg_path));
INSERT INTO writer VALUES (1, '2024-01-01 00:00:00');
CREATE TABLE stale ENGINE = IcebergLocal((SELECT path FROM iceberg_path));
SELECT * FROM stale FORMAT Null;

ALTER TABLE writer DROP COLUMN ts;
ALTER TABLE writer ADD COLUMN ts Nullable(String);
INSERT INTO writer VALUES (2, 'hello');

SET session_timezone = 'Asia/Shanghai';
ALTER TABLE stale DELETE WHERE ts = 'hello' SETTINGS mutations_sync = 2;
SELECT * FROM writer ORDER BY x;

DROP TABLE stale;
DROP TABLE writer;
