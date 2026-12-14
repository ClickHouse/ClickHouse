-- A codec that applies only to floating-point types (FPC, ALP), given without a column type as the default codec
-- (`default_compression_codec`) or as the codec of TTL ... RECOMPRESS, would also be applied to the other columns, so CREATE
-- and ALTER reject it.

SET allow_suspicious_codecs = 0;

DROP TABLE IF EXISTS t_fp_codec;
DROP TABLE IF EXISTS t_fp_codec_bytes;

CREATE TABLE t_fp_codec (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS default_compression_codec = 'FPC'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_fp_codec (d DateTime, x UInt32) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(FPC); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_fp_codec (d DateTime, x UInt32, f Float64) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_fp_codec MODIFY SETTING default_compression_codec = 'FPC'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_fp_codec MODIFY TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(ALP); -- { serverError BAD_ARGUMENTS }

-- The marks and primary key codecs compress the marks and the index as bytes, which FPC and ALP can do.
CREATE TABLE t_fp_codec_bytes (s String) ENGINE = MergeTree ORDER BY s
SETTINGS compress_marks = 1, compress_primary_key = 1, marks_compression_codec = 'FPC, LZ4', primary_key_compression_codec = 'FPC';
ALTER TABLE t_fp_codec_bytes MODIFY SETTING marks_compression_codec = 'ALP';
INSERT INTO t_fp_codec_bytes SELECT toString(number) FROM numbers(1000);
SELECT count() FROM t_fp_codec_bytes WHERE s = '42';
DROP TABLE t_fp_codec_bytes;

-- `FirstApplicable` applies the codec to the floating-point columns only.
ALTER TABLE t_fp_codec MODIFY SETTING default_compression_codec = 'FirstApplicable(FPC, ZSTD(1))';
ALTER TABLE t_fp_codec MODIFY TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(FirstApplicable(FPC, ZSTD(1)));
INSERT INTO t_fp_codec VALUES ('2000-01-01', 1, 0.5);
INSERT INTO t_fp_codec VALUES ('2000-01-02', 2, 1.5);
OPTIMIZE TABLE t_fp_codec FINAL;
SELECT count(), sum(x), sum(f) FROM t_fp_codec;
DROP TABLE t_fp_codec;

-- `allow_suspicious_codecs` skips the check, and a table stored with such a codec loads without it.
SET allow_suspicious_codecs = 1;
CREATE TABLE t_fp_codec (d DateTime, f Float64) ENGINE = MergeTree ORDER BY tuple()
TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(FPC)
SETTINGS default_compression_codec = 'FPC';
SET allow_suspicious_codecs = 0;
DETACH TABLE t_fp_codec;
ATTACH TABLE t_fp_codec;
SELECT count() FROM t_fp_codec;
DROP TABLE t_fp_codec;
