-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: Iceberg needs Avro for its metadata
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, iceberg_delete_data_on_drop = 0;
-- The `IcebergLocal` path is computed by a subquery, which is refused in engine arguments by default.
SET allow_nondeterministic_engine_arguments = 1;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06524_allow_ignored_column_codecs_alter/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

-- With `allow_ignored_column_codecs`, ALTER accepts a codec that the engine ignores, except a codec that can encrypt.
SET allow_ignored_column_codecs = 1;
CREATE TABLE t (id Int64) ENGINE = IcebergLocal((SELECT path FROM iceberg_path), 'Parquet');
ALTER TABLE t ADD COLUMN s Nullable(String) CODEC(ZSTD(1));
ALTER TABLE t MODIFY COLUMN id Int64 CODEC(Delta, ZSTD(1));
SELECT name, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY name;
ALTER TABLE t ADD COLUMN s2 Nullable(String) CODEC(AES_128_GCM_SIV); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t MODIFY COLUMN s Nullable(String) CODEC(AES_128_GCM_SIV); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t MODIFY COLUMN id CODEC(FirstApplicable(T64, AES_128_GCM_SIV)); -- { serverError ILLEGAL_COLUMN }
-- An `Alias` forwards the ALTER to its target.
CREATE TABLE t_alias ENGINE = Alias('t');
ALTER TABLE t_alias ADD COLUMN s2 Nullable(String) CODEC(AES_128_GCM_SIV); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_alias ADD COLUMN s2 Nullable(String) CODEC(ZSTD(1));
SELECT name, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY name;
DROP TABLE t_alias;
DROP TABLE t;
