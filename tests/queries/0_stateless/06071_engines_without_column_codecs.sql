-- Tags: no-fasttest, log-engine, memory-engine
-- Tag no-fasttest: the encryption codecs depend on OpenSSL
-- Tag log-engine, memory-engine: the test is about these engines, so they must not be replaced with MergeTree

-- Engines that store table data without applying column codecs refuse every codec.
CREATE TABLE t_mt (k UInt64 CODEC(Delta, ZSTD(1)), s String CODEC(AES_128_GCM_SIV)) ENGINE = MergeTree ORDER BY k;

CREATE TABLE t_stripelog (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_stripelog (k UInt64, s String CODEC(ZSTD(1))) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_set (s String CODEC(NONE)) ENGINE = Set; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_join (k UInt64 CODEC(Delta, LZ4), s String) ENGINE = Join(ANY, LEFT, k); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_file (k UInt64, s String CODEC(LZ4HC)) ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_rocksdb (k UInt64, s String CODEC(AES_256_GCM_SIV)) ENGINE = EmbeddedRocksDB PRIMARY KEY k; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_sqlite (s String CODEC(AES_128_GCM_SIV)) ENGINE = SQLite('06071.sqlite', 'tbl'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_iceberg (s String CODEC(AES_128_GCM_SIV)) ENGINE = IcebergLocal('06071_iceberg', 'Parquet'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_s3 (s String CODEC(ZSTD)) ENGINE = S3('http://localhost:11111/test/06071.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_url (s String CODEC(ZSTD)) ENGINE = URL('http://localhost:11111/06071.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_keepermap (k UInt64, s String CODEC(ZSTD)) ENGINE = KeeperMap('/06071') PRIMARY KEY k; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_file_function (k UInt64, s String CODEC(LZ4)) AS file(currentDatabase() || '_06071.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_url_file (k UInt64, s String CODEC(LZ4)) ENGINE = URL('file://' || currentDatabase() || '_06071_url.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_url_function (k UInt64, s String CODEC(LZ4)) AS url('file://' || currentDatabase() || '_06071_url.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_file_function_structure (s String) AS file(currentDatabase() || '_06071_structure.tsv', 'TSV', 's String CODEC(AES_128_GCM_SIV)'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_file_function_structure AS file(currentDatabase() || '_06071_structure.tsv', 'TSV', 's String CODEC(AES_128_GCM_SIV)'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_file_function_structure (s String) AS file(currentDatabase() || '_06071_structure.tsv', 'TSV', 's String');
INSERT INTO FUNCTION file(currentDatabase() || '_06071_insert.tsv', 'TSV', 's String CODEC(AES_128_GCM_SIV)') VALUES ('secret'); -- { serverError ILLEGAL_COLUMN }
INSERT INTO FUNCTION url('file://' || currentDatabase() || '_06071_insert_url.tsv', 'TSV', 's String CODEC(ZSTD)') VALUES ('secret'); -- { serverError ILLEGAL_COLUMN }
INSERT INTO FUNCTION file(currentDatabase() || '_06071_insert.tsv', 'TSV', 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('secret');
-- Reading applies no codec, so a codec in the structure is not refused there.
SELECT * FROM file(currentDatabase() || '_06071_insert.tsv', 'TSV', 's String CODEC(ZSTD)');
INSERT INTO FUNCTION null('s String CODEC(ZSTD)') VALUES ('secret');
SET enable_subcolumn_codecs = 1;
CREATE TABLE t_file_function_subcolumn (k UInt64, p Tuple(a String), CODEC p.a (ZSTD)) AS file(currentDatabase() || '_06071.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_url_function_subcolumn (k UInt64, p Tuple(a String), CODEC p.a (ZSTD)) AS url('file://' || currentDatabase() || '_06071_url.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TEMPORARY TABLE t_tmp (s String CODEC(ZSTD)) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW t_mv (k UInt64, s String CODEC(ZSTD)) ENGINE = StripeLog AS SELECT k, s FROM t_mt; -- { serverError ILLEGAL_COLUMN }

-- `CREATE TABLE ... AS` another table drops the copied codecs, but refuses a copied encryption codec.
CREATE TABLE t_mt_zstd (k UInt64 CODEC(Delta, ZSTD(1)), s String CODEC(ZSTD(3)), f UInt64 CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = MergeTree ORDER BY k
    SETTINGS ratio_of_defaults_for_sparse_serialization = 1;
CREATE TABLE t_mt_sub (k UInt64, p Tuple(a String, b String), CODEC p.a (ZSTD)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_as_stripelog AS t_mt_zstd ENGINE = StripeLog;
CREATE TABLE t_as_copied_engine AS t_as_stripelog;
CREATE TABLE t_as_s3 AS t_mt_zstd ENGINE = S3('http://localhost:11111/test/06071_as.tsv', NOSIGN, 'TSV');
CREATE TABLE t_as_kafka AS t_mt_zstd ENGINE = Kafka SETTINGS kafka_broker_list = 'localhost:10000', kafka_topic_list = 'test', kafka_group_name = 'test', kafka_format = 'JSONEachRow';
CREATE TABLE t_as_sub AS t_mt_sub ENGINE = StripeLog;
-- `ZSTD` matches every remaining type, so the encryption alternative is unreachable.
CREATE TABLE t_mt_dynamic
(
    x Dynamic CODEC(FirstApplicable(T64, ZSTD, AES_128_GCM_SIV)),
    j JSON CODEC(FirstApplicable(ZSTD, AES_128_GCM_SIV))
)
ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_mt_default (x UInt64 CODEC(Delta, Default)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_as_dynamic AS t_mt_dynamic ENGINE = File(JSONEachRow);
CREATE TABLE t_as_default AS t_mt_default ENGINE = StripeLog;
CREATE TABLE t_merge_zstd (k UInt64 CODEC(Delta, ZSTD(1)), s String CODEC(ZSTD(3))) ENGINE = Merge(currentDatabase(), '^t_mt_zstd$');
CREATE TABLE t_as_merge AS t_merge_zstd ENGINE = StripeLog;
INSERT INTO t_as_stripelog VALUES (1, 'a', 2);
SELECT * FROM t_as_stripelog;
SELECT name, create_table_query LIKE '%CODEC%' FROM system.tables
WHERE database = currentDatabase() AND name IN ('t_as_stripelog', 't_as_copied_engine', 't_as_s3', 't_as_kafka', 't_as_merge', 't_as_sub', 't_as_dynamic', 't_as_default')
ORDER BY name;
CREATE TABLE t_mt_first_aes (s String CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_mt_sub_aes (k UInt64, p Tuple(a String, b String), CODEC p.a (AES_128_GCM_SIV)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_as AS t_mt ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as AS t_mt ENGINE = S3('http://localhost:11111/test/06071_as.tsv', NOSIGN, 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as AS t_mt_first_aes ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as AS t_mt_sub_aes ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
-- `FirstApplicable` selects for the streams of a `Dynamic` or `JSON` value at write time, and `Default` stands for a default
-- codec of the source table.
CREATE TABLE t_mt_dynamic_aes (x Dynamic CODEC(FirstApplicable(Multiple(T64, AES_128_GCM_SIV), ZSTD))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_mt_json_aes (j JSON CODEC(FirstApplicable(Multiple(T64, AES_128_GCM_SIV), ZSTD))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_mt_fallback_aes (x Dynamic CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_mt_default_aes (x UInt64 CODEC(Delta, Default)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS default_compression_codec = 'LZ4, AES_128_GCM_SIV';
CREATE TABLE t_mt_recompress_aes (d Date, x UInt64 CODEC(Delta, Default)) ENGINE = MergeTree ORDER BY tuple()
    TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(AES_128_GCM_SIV);
CREATE TABLE t_as AS t_mt_dynamic_aes ENGINE = File(JSONEachRow); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as AS t_mt_json_aes ENGINE = File(JSONEachRow); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as AS t_mt_fallback_aes ENGINE = File(JSONEachRow); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as AS t_mt_default_aes ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as AS t_mt_recompress_aes ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_alias_default_aes ENGINE = Alias('t_mt_default_aes');
CREATE TABLE t_as AS t_alias_default_aes ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW t_mv_default_aes (x UInt64 CODEC(Delta, Default)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS default_compression_codec = 'LZ4, AES_128_GCM_SIV' AS SELECT x FROM t_mt_default_aes;
CREATE TABLE t_as AS t_mv_default_aes ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW t_mv_to_alias TO t_alias_default_aes (x UInt64 CODEC(Delta, Default)) AS SELECT x FROM t_mt_default_aes;
CREATE TABLE t_as AS t_mv_to_alias ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
-- A source that does not compress the data itself, such as `Merge` or `Distributed`, does not tell what `Default` stands for,
-- nor whether the data is sparse.
CREATE TABLE t_merge_default_aes AS t_mt_default_aes ENGINE = Merge(currentDatabase(), '^t_mt_default_aes$');
CREATE TABLE t_as AS t_merge_default_aes ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_distributed_default_aes AS t_mt_default_aes ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_mt_default_aes);
CREATE TABLE t_as AS t_distributed_default_aes ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_merge_default AS t_mt_default ENGINE = Merge(currentDatabase(), '^t_mt_default$');
CREATE TABLE t_as AS t_merge_default ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_merge_dense AS t_mt_zstd ENGINE = Merge(currentDatabase(), '^t_mt_zstd$');
CREATE TABLE t_as AS t_merge_dense ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
-- A sparse column has the structural stream `SparseOffsets`, for which `FirstApplicable(T64, ...)` skips `T64`.
CREATE TABLE t_mt_sparse_aes (x UInt64 CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 0.5;
CREATE TABLE t_mt_dense (x UInt64 CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_mt_sparse_aes SELECT if(number % 100 = 0, number, 0) FROM numbers(10000);
INSERT INTO t_mt_dense SELECT if(number % 100 = 0, number, 0) FROM numbers(10000);
SELECT * FROM
(
    SELECT 'sparse', substream, mapKeys(codec_block_counts) FROM mergeTreeCodecBlockCounts(currentDatabase(), t_mt_sparse_aes)
    UNION ALL SELECT 'dense', substream, mapKeys(codec_block_counts) FROM mergeTreeCodecBlockCounts(currentDatabase(), t_mt_dense)
)
ORDER BY ALL;
CREATE TABLE t_as AS t_mt_sparse_aes ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_mt_sparse_sub_aes (k UInt64, p Tuple(a UInt64, b String), CODEC p.a (FirstApplicable(T64, AES_128_GCM_SIV)))
    ENGINE = MergeTree ORDER BY k SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;
CREATE TABLE t_as AS t_mt_sparse_sub_aes ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as_dense AS t_mt_dense ENGINE = File(TSV);
-- With parallel replicas every replica would run this INSERT into the same local file.
INSERT INTO t_as_dense SELECT * FROM t_mt_dense SETTINGS parallel_distributed_insert_select = 0;
SELECT count(), sum(x) FROM t_as_dense;

-- A TimeSeries table generates no codecs for an inner table of these engines, and refuses a declared one.
SET allow_experimental_time_series_table = 1;
CREATE TABLE t_ts ENGINE = TimeSeries SETTINGS version = 7, recent_samples_ttl_seconds = 0 SAMPLES ENGINE = File(TSV);
CREATE TABLE t_ts_url ENGINE = TimeSeries SETTINGS version = 7, recent_samples_ttl_seconds = 0
    SAMPLES ENGINE = URL('file://' || currentDatabase() || '_06071_ts.tsv', 'TSV');
CREATE TABLE t_ts_codec ENGINE = TimeSeries SETTINGS version = 7, recent_samples_ttl_seconds = 0
    SAMPLES INNER COLUMNS (value Float64 CODEC(ZSTD)) SAMPLES ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }

-- ALTER refuses them as well.
CREATE TABLE t_stripelog (k UInt64, s String) ENGINE = StripeLog;
ALTER TABLE t_stripelog ADD COLUMN e String CODEC(ZSTD); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_stripelog MODIFY COLUMN s String CODEC(ZSTD); -- { serverError ILLEGAL_COLUMN }

-- An EPHEMERAL column is never stored, so its codec does not matter.
CREATE TABLE t_ephemeral (k UInt64, e String EPHEMERAL '' CODEC(ZSTD), s String DEFAULT e) ENGINE = StripeLog;
INSERT INTO t_ephemeral (k, e) VALUES (1, 'a');
SELECT * FROM t_ephemeral;

-- Engines that apply column codecs, or store no table data of their own, accept them.
CREATE TABLE t_log (k UInt64 CODEC(ZSTD(1)), s String CODEC(AES_128_GCM_SIV)) ENGINE = Log;
CREATE TABLE t_tinylog (k UInt64 CODEC(ZSTD(1)), s String CODEC(AES_256_GCM_SIV)) ENGINE = TinyLog;
CREATE TABLE t_memory AS t_mt ENGINE = Memory;
CREATE TABLE t_distributed AS t_mt ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_mt);
CREATE TABLE t_merge AS t_mt ENGINE = Merge(currentDatabase(), '^t_mt$');
CREATE TABLE t_null AS t_mt ENGINE = Null;
CREATE TABLE t_buffer AS t_mt ENGINE = Buffer(currentDatabase(), t_mt, 1, 10, 100, 10000, 1000000, 10000000, 100000000);
CREATE TABLE t_generate AS t_mt ENGINE = GenerateRandom;
INSERT INTO t_mt VALUES (1, 'a');
INSERT INTO t_log VALUES (1, 'a');
INSERT INTO t_tinylog VALUES (1, 'a');
INSERT INTO t_memory VALUES (1, 'a');
SELECT * FROM t_log;
SELECT * FROM t_tinylog;
SELECT * FROM t_memory;
SELECT count() FROM t_distributed;
SELECT count() FROM t_merge;
SELECT create_table_query LIKE '%CODEC(AES_128_GCM_SIV)%' FROM system.tables WHERE database = currentDatabase() AND name = 't_memory';

DROP TABLE t_as_dense;
DROP TABLE t_mt_sparse_sub_aes;
DROP TABLE t_mt_dense;
DROP TABLE t_mt_sparse_aes;
DROP TABLE t_merge_dense;
DROP TABLE t_mv_to_alias;
DROP TABLE t_mv_default_aes;
DROP TABLE t_merge_default;
DROP TABLE t_distributed_default_aes;
DROP TABLE t_merge_default_aes;
DROP TABLE t_alias_default_aes;
DROP TABLE t_mt_recompress_aes;
DROP TABLE t_mt_default_aes;
DROP TABLE t_mt_fallback_aes;
DROP TABLE t_mt_json_aes;
DROP TABLE t_mt_dynamic_aes;
DROP TABLE t_mt_sub_aes;
DROP TABLE t_mt_first_aes;
DROP TABLE t_as_default;
DROP TABLE t_as_dynamic;
DROP TABLE t_mt_default;
DROP TABLE t_mt_dynamic;
DROP TABLE t_as_sub;
DROP TABLE t_as_kafka;
DROP TABLE t_as_merge;
DROP TABLE t_merge_zstd;
DROP TABLE t_as_s3;
DROP TABLE t_as_copied_engine;
DROP TABLE t_as_stripelog;
DROP TABLE t_mt_sub;
DROP TABLE t_mt_zstd;
DROP TABLE t_ts_url;
DROP TABLE t_ts;
DROP TABLE t_generate;
DROP TABLE t_buffer;
DROP TABLE t_null;
DROP TABLE t_merge;
DROP TABLE t_distributed;
DROP TABLE t_memory;
DROP TABLE t_tinylog;
DROP TABLE t_log;
DROP TABLE t_ephemeral;
DROP TABLE t_stripelog;
DROP TABLE t_file_function_structure;
DROP TABLE t_mt;
