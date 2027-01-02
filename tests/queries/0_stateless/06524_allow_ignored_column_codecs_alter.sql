-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: Iceberg needs Avro for its metadata, and the Hive library is missing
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
-- A change of the type keeps the codec, which can encrypt the new type: `PCO` does not apply to a 16-byte decimal.
SET enable_pco_codec = 1;
ALTER TABLE t ADD COLUMN d Nullable(Decimal(9, 2)) CODEC(FirstApplicable(PCO, Multiple(GCD, ZSTD(1), AES_128_GCM_SIV), ZSTD(1)));
ALTER TABLE t MODIFY COLUMN d Nullable(Decimal(18, 2));
ALTER TABLE t MODIFY COLUMN d Nullable(Decimal(20, 2)); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_alias MODIFY COLUMN d Nullable(Decimal(20, 2)); -- { serverError ILLEGAL_COLUMN }
SET allow_ignored_column_codecs = 0;
ALTER TABLE t MODIFY COLUMN d Nullable(Decimal(20, 2)); -- { serverError ILLEGAL_COLUMN }
SELECT type, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 'd';
SET allow_ignored_column_codecs = 1;
ALTER TABLE t MODIFY COLUMN d Nullable(Decimal(20, 2)) CODEC(ZSTD(1));
-- A codec that cannot encrypt the new type is kept, whatever the setting is.
SET allow_ignored_column_codecs = 0;
ALTER TABLE t MODIFY COLUMN d Nullable(Decimal(22, 2));
SELECT type, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 'd';
DROP TABLE t_alias;
DROP TABLE t;
-- The type change sees the codec that an earlier command of the same ALTER set or removed. An Iceberg table takes one command per ALTER.
SET allow_ignored_column_codecs = 1;
CREATE TABLE t_hive (id UInt32) ENGINE = Hive('thrift://localhost:9083', 'db', 't') PARTITION BY id;
ALTER TABLE t_hive ADD COLUMN d Decimal(9, 2) CODEC(FirstApplicable(PCO, Multiple(GCD, ZSTD(1), AES_128_GCM_SIV), ZSTD(1))), MODIFY COLUMN d Decimal(20, 2); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_hive ADD COLUMN n Nested(a Decimal(9, 2)) CODEC(FirstApplicable(PCO, Multiple(GCD, ZSTD(1), AES_128_GCM_SIV), ZSTD(1))), MODIFY COLUMN `n.a` Array(Decimal(20, 2)); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_hive ADD COLUMN d Decimal(9, 2), ADD COLUMN e Decimal(9, 2) CODEC(FirstApplicable(PCO, Multiple(GCD, ZSTD(1), AES_128_GCM_SIV), ZSTD(1))), ADD COLUMN f Decimal(9, 2) CODEC(FirstApplicable(PCO, Multiple(GCD, ZSTD(1), AES_128_GCM_SIV), ZSTD(1)));
ALTER TABLE t_hive MODIFY COLUMN d CODEC(FirstApplicable(PCO, Multiple(GCD, ZSTD(1), AES_128_GCM_SIV), ZSTD(1))), MODIFY COLUMN d Decimal(20, 2); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_hive MODIFY COLUMN e CODEC(ZSTD(1)), MODIFY COLUMN e Decimal(20, 2), MODIFY COLUMN f REMOVE CODEC, MODIFY COLUMN f Decimal(20, 2);
SELECT name, type, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_hive' ORDER BY name;
DROP TABLE t_hive;
