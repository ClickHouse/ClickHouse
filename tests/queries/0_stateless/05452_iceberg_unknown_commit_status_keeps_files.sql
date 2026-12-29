-- Tags: no-fasttest, no-parallel, no-replicated-database
-- Tag no-fasttest: requires `IcebergLocal` (USE_AVRO).
-- Tag no-parallel: toggles a process-global failpoint, which another Iceberg insert could consume.
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

-- A commit with an unknown status may have published its metadata file, so the insert
-- must keep the data files and the manifests it references, also when the sink is destroyed.

SET allow_nondeterministic_engine_arguments = 1;
SET allow_insert_into_iceberg = 1;
SET use_iceberg_metadata_files_cache = 0;
SET iceberg_delete_data_on_drop = 0;
SET async_insert = 0;

-- `DROP TABLE` keeps the files, so every run uses a location of its own: a rerun in the same database
-- must not find the metadata of the previous one.
CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/05452_iceberg_unknown_commit_status_keeps_files_', toString(generateUUIDv4()), '/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE t (id Int64)
ENGINE = IcebergLocal((SELECT path FROM iceberg_path), 'Parquet')
SETTINGS allow_experimental_iceberg_compaction = 0;

INSERT INTO t VALUES (1);

SYSTEM ENABLE FAILPOINT iceberg_writes_fail_version_hint_after_publication;
INSERT INTO t VALUES (2); -- { serverError ICEBERG_COMMIT_STATE_UNKNOWN }
SYSTEM DISABLE FAILPOINT iceberg_writes_fail_version_hint_after_publication;

-- The metadata file of the second insert was published: its rows must be readable.
SELECT id FROM t ORDER BY id;

DROP TABLE t;
