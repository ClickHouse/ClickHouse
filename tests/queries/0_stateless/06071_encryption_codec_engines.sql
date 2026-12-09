-- Tags: no-fasttest, log-engine, memory-engine
-- Tag no-fasttest: the encryption codecs depend on OpenSSL
-- Tag log-engine, memory-engine: the test is about these engines, so they must not be replaced with MergeTree

-- Engines that store data on disk without applying column codecs refuse the encryption codecs.
CREATE TABLE t_mt (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = MergeTree ORDER BY k;

CREATE TABLE t_stripelog (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_set (s String CODEC(AES_256_GCM_SIV)) ENGINE = Set; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_join (k UInt64, s String CODEC(LZ4, AES_128_GCM_SIV)) ENGINE = Join(ANY, LEFT, k); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_file (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_rocksdb (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = EmbeddedRocksDB PRIMARY KEY k; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_as AS t_mt ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_file_function (k UInt64, s String CODEC(AES_128_GCM_SIV)) AS file(currentDatabase() || '_06071.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_first_applicable (s String CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_first_applicable_sizes (a Array(UInt64) CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_url_file (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = URL('file://' || currentDatabase() || '_06071_url.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_url_function (k UInt64, s String CODEC(AES_128_GCM_SIV)) AS url('file://' || currentDatabase() || '_06071_url.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TEMPORARY TABLE t_tmp (s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW t_mv (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog AS SELECT k, s FROM t_mt; -- { serverError ILLEGAL_COLUMN }

-- Other codecs are still accepted, also type-dependent ones on a composite column, and these engines have no ALTER that
-- could add the codec.
CREATE TABLE t_stripelog (k UInt64 CODEC(FirstApplicable(T64, AES_128_GCM_SIV)), s String CODEC(ZSTD(1)), a Array(Int64) CODEC(T64, LZ4)) ENGINE = StripeLog;
ALTER TABLE t_stripelog ADD COLUMN e String CODEC(AES_128_GCM_SIV); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_stripelog MODIFY COLUMN s String CODEC(AES_128_GCM_SIV); -- { serverError NOT_IMPLEMENTED }

-- An EPHEMERAL column is never stored, so its codec does not matter.
CREATE TABLE t_ephemeral (k UInt64, e String EPHEMERAL '' CODEC(AES_128_GCM_SIV), s String DEFAULT e) ENGINE = StripeLog;
INSERT INTO t_ephemeral (k, e) VALUES (1, 'a');
SELECT * FROM t_ephemeral;

-- Engines that encrypt the column, or store no data on disk, accept the codecs.
CREATE TABLE t_log (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = Log;
CREATE TABLE t_tinylog (k UInt64, s String CODEC(AES_256_GCM_SIV)) ENGINE = TinyLog;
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

DROP TABLE t_null;
DROP TABLE t_merge;
DROP TABLE t_distributed;
DROP TABLE t_memory;
DROP TABLE t_tinylog;
DROP TABLE t_log;
DROP TABLE t_ephemeral;
DROP TABLE t_stripelog;
DROP TABLE t_mt;
