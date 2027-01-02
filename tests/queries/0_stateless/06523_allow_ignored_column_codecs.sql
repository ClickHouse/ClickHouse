-- Tags: no-fasttest, log-engine
-- Tag no-fasttest: the encryption codecs depend on OpenSSL
-- Tag log-engine: the test is about StripeLog, so it must not be replaced with MergeTree

-- `allow_ignored_column_codecs` allows a codec that the table engine ignores, except a codec that can encrypt.
CREATE TABLE t_refused (k UInt64 CODEC(ZSTD(1))) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }

-- Before 27.1 there was no check.
SET compatibility = '26.12';
CREATE TABLE t_compatibility (k UInt64 CODEC(ZSTD(1))) ENGINE = StripeLog;
CREATE TABLE t_refused (s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
SET compatibility = '';
CREATE TABLE t_refused (k UInt64 CODEC(ZSTD(1))) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }

SET allow_ignored_column_codecs = 1;
SET enable_subcolumn_codecs = 1;
SET enable_quantized_codec = 1;

CREATE TABLE t_stripelog (k UInt64 CODEC(Delta, ZSTD(1)), d String CODEC(Default)) ENGINE = StripeLog;
CREATE TABLE t_file (k UInt64 CODEC(ZSTD(1))) ENGINE = File(TSV);
CREATE TABLE t_s3 (k UInt64 CODEC(ZSTD(1))) ENGINE = S3('http://localhost:11111/test/06523.tsv', NOSIGN, 'TSV');
CREATE TABLE t_url (k UInt64 CODEC(ZSTD(1))) ENGINE = URL('http://localhost:11111/06523.tsv', 'TSV');
CREATE TABLE t_function (k UInt64 CODEC(ZSTD(1))) AS file(currentDatabase() || '_06523.tsv', 'TSV', 'k UInt64 CODEC(ZSTD(3))');
CREATE MATERIALIZED VIEW t_mv (k UInt64 CODEC(ZSTD(1))) ENGINE = StripeLog AS SELECT k FROM t_stripelog;

INSERT INTO t_stripelog VALUES (1, 'a');
INSERT INTO t_file VALUES (2);
INSERT INTO FUNCTION file(currentDatabase() || '_06523.tsv', 'TSV', 'k UInt64 CODEC(ZSTD(1))') SETTINGS engine_file_truncate_on_insert = 1 VALUES (3);
SELECT * FROM t_stripelog;
SELECT * FROM t_mv;
SELECT * FROM t_file;
SELECT * FROM t_function;
SELECT if(startsWith(table, '.inner'), 'inner table of t_mv', table) AS t, name, compression_codec
FROM system.columns WHERE database = currentDatabase() AND compression_codec != '' ORDER BY ALL;

-- A codec that can encrypt is refused on every route.
CREATE TABLE t_refused (s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused (s String CODEC(ZSTD(1), AES_128_GCM_SIV)) ENGINE = File(TSV); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused (s String CODEC(AES_128_GCM_SIV)) ENGINE = S3('http://localhost:11111/test/06523.tsv', NOSIGN, 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused (s String CODEC(AES_128_GCM_SIV)) ENGINE = URL('http://localhost:11111/06523.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused (s String CODEC(AES_128_GCM_SIV)) AS file(currentDatabase() || '_06523_refused.tsv', 'TSV'); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused (s String) AS file(currentDatabase() || '_06523_refused.tsv', 'TSV', 's String CODEC(AES_128_GCM_SIV)'); -- { serverError ILLEGAL_COLUMN }
INSERT INTO FUNCTION file(currentDatabase() || '_06523_refused.tsv', 'TSV', 's String CODEC(AES_128_GCM_SIV)') VALUES ('secret'); -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW t_refused (k UInt64 CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog AS SELECT k FROM t_stripelog; -- { serverError ILLEGAL_COLUMN }
-- `T64` does not apply to the offsets of a sparse column, nor to every type that a `Dynamic` value can have.
CREATE TABLE t_refused (x UInt64 CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused (x Dynamic CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = File(JSONEachRow); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused (p Tuple(a String), CODEC p.a (AES_128_GCM_SIV)) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }

-- Other checks do not depend on the setting.
CREATE TABLE t_refused (p Tuple(a String), CODEC p.a (ZSTD(1))) ENGINE = StripeLog; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE t_refused (v Array(Float32) CODEC(Quantized('int8', 8))) ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }

-- `CREATE TABLE ... AS` drops the copied codecs. `Default` stands for the default codec of the source, which can encrypt.
CREATE TABLE t_mt (x UInt64 CODEC(Delta, ZSTD(1))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_mt_aes (x UInt64 CODEC(Delta, Default)) ENGINE = MergeTree ORDER BY tuple() SETTINGS default_compression_codec = 'AES_128_GCM_SIV';
CREATE TABLE t_mt_recompress_aes (d Date, x UInt64 CODEC(Delta, Default)) ENGINE = MergeTree ORDER BY tuple()
    TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(AES_128_GCM_SIV);
CREATE TABLE t_alias_aes ENGINE = Alias('t_mt_aes');
CREATE TABLE t_merge_aes AS t_mt_aes ENGINE = Merge(currentDatabase(), '^t_mt_aes$');
CREATE MATERIALIZED VIEW t_mv_aes TO t_mt_aes (x UInt64 CODEC(Delta, Default)) AS SELECT x FROM t_mt;
CREATE TABLE t_as AS t_mt ENGINE = StripeLog;
SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 't_as' AND compression_codec != '';
CREATE TABLE t_refused AS t_mt_aes ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused AS t_mt_recompress_aes ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused AS t_alias_aes ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused AS t_merge_aes ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE t_refused AS t_mv_aes ENGINE = StripeLog; -- { serverError ILLEGAL_COLUMN }

DROP TABLE t_as;
DROP TABLE t_mv_aes;
DROP TABLE t_merge_aes;
DROP TABLE t_alias_aes;
DROP TABLE t_mt_recompress_aes;
DROP TABLE t_mt_aes;
DROP TABLE t_mt;
DROP TABLE t_mv;
DROP TABLE t_function;
DROP TABLE t_url;
DROP TABLE t_s3;
DROP TABLE t_file;
DROP TABLE t_stripelog;
DROP TABLE t_compatibility;
