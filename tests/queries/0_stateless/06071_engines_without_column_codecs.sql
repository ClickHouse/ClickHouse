-- Tags: no-fasttest, log-engine, memory-engine
-- Tag no-fasttest: the encryption codecs depend on OpenSSL
-- Tag log-engine, memory-engine: the test is about these engines, so they must not be replaced with MergeTree

-- Engines that store data on disk without applying column codecs refuse every codec.
CREATE TABLE t_mt (k UInt64 CODEC(Delta, ZSTD(1)), s String CODEC(AES_128_GCM_SIV)) ENGINE = MergeTree ORDER BY k;

CREATE TABLE t_stripelog (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_stripelog (k UInt64, s String CODEC(ZSTD(1))) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_set (s String CODEC(NONE)) ENGINE = Set; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_join (k UInt64 CODEC(Delta, LZ4), s String) ENGINE = Join(ANY, LEFT, k); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_file (k UInt64, s String CODEC(LZ4HC)) ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_rocksdb (k UInt64, s String CODEC(AES_256_GCM_SIV)) ENGINE = EmbeddedRocksDB PRIMARY KEY k; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as AS t_mt ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_file_function (k UInt64, s String CODEC(LZ4)) AS file(currentDatabase() || '_06071.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_url_file (k UInt64, s String CODEC(LZ4)) ENGINE = URL('file://' || currentDatabase() || '_06071_url.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_url_function (k UInt64, s String CODEC(LZ4)) AS url('file://' || currentDatabase() || '_06071_url.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
SET enable_subcolumn_codecs = 1;
CREATE TABLE t_file_function_subcolumn (k UInt64, p Tuple(a String), CODEC p.a (ZSTD)) AS file(currentDatabase() || '_06071.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_url_function_subcolumn (k UInt64, p Tuple(a String), CODEC p.a (ZSTD)) AS url('file://' || currentDatabase() || '_06071_url.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TEMPORARY TABLE t_tmp (s String CODEC(ZSTD)) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW t_mv (k UInt64, s String CODEC(ZSTD)) ENGINE = StripeLog AS SELECT k, s FROM t_mt; -- { serverError ILLEGAL_COLUMN }

-- A TimeSeries table generates no codecs for an inner table of these engines, and refuses a declared one.
SET allow_experimental_time_series_table = 1;
CREATE TABLE t_ts ENGINE = TimeSeries SETTINGS version = 7, recent_samples_ttl_seconds = 0 SAMPLES ENGINE = File(TSV);
CREATE TABLE t_ts_url ENGINE = TimeSeries SETTINGS version = 7, recent_samples_ttl_seconds = 0
    SAMPLES ENGINE = URL('file://' || currentDatabase() || '_06071_ts.tsv', 'TSV');
CREATE TABLE t_ts_codec ENGINE = TimeSeries SETTINGS version = 7, recent_samples_ttl_seconds = 0
    SAMPLES INNER COLUMNS (value Float64 CODEC(ZSTD)) SAMPLES ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }

-- These engines have no ALTER that could add a codec.
CREATE TABLE t_stripelog (k UInt64, s String) ENGINE = StripeLog;
ALTER TABLE t_stripelog ADD COLUMN e String CODEC(ZSTD); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_stripelog MODIFY COLUMN s String CODEC(ZSTD); -- { serverError NOT_IMPLEMENTED }

-- An EPHEMERAL column is never stored, so its codec does not matter.
CREATE TABLE t_ephemeral (k UInt64, e String EPHEMERAL '' CODEC(ZSTD), s String DEFAULT e) ENGINE = StripeLog;
INSERT INTO t_ephemeral (k, e) VALUES (1, 'a');
SELECT * FROM t_ephemeral;

-- Engines that apply column codecs, or store no data on disk, accept them.
CREATE TABLE t_log (k UInt64 CODEC(ZSTD(1)), s String CODEC(AES_128_GCM_SIV)) ENGINE = Log;
CREATE TABLE t_tinylog (k UInt64 CODEC(ZSTD(1)), s String CODEC(AES_256_GCM_SIV)) ENGINE = TinyLog;
CREATE TABLE t_memory AS t_mt ENGINE = Memory;
CREATE TABLE t_distributed AS t_mt ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_mt);
CREATE TABLE t_merge AS t_mt ENGINE = Merge(currentDatabase(), '^t_mt$');
CREATE TABLE t_null AS t_mt ENGINE = Null;
INSERT INTO t_mt VALUES (1, 'a');
INSERT INTO t_log VALUES (1, 'a');
INSERT INTO t_tinylog VALUES (1, 'a');
INSERT INTO t_memory VALUES (1, 'a');
SELECT * FROM t_log;
SELECT * FROM t_tinylog;
SELECT * FROM t_memory;
SELECT count() FROM t_distributed;
SELECT count() FROM t_merge;

DROP TABLE t_ts_url;
DROP TABLE t_ts;
DROP TABLE t_null;
DROP TABLE t_merge;
DROP TABLE t_distributed;
DROP TABLE t_memory;
DROP TABLE t_tinylog;
DROP TABLE t_log;
DROP TABLE t_ephemeral;
DROP TABLE t_stripelog;
DROP TABLE t_mt;
