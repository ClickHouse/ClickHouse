-- A codec that is applicable only to some data types (T64, DoubleDelta, GCD, FPC, ALP) would also be applied to data of
-- other types where the data type is not known in advance: as the default codec (`default_compression_codec`), as the codec
-- of TTL ... RECOMPRESS, or for a Dynamic or JSON column, whose values get their data types at insert. CREATE and ALTER
-- reject it there. Delta and Gorilla take a fixed width without a data type and are accepted.

SET allow_suspicious_codecs = 0;

DROP TABLE IF EXISTS t_codec;
DROP TABLE IF EXISTS t_codec_bytes;
DROP TABLE IF EXISTS t_codec_width;
DROP TABLE IF EXISTS t_codec_dynamic;
DROP TABLE IF EXISTS t_codec_retype;

CREATE TABLE t_codec (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS default_compression_codec = 'FPC'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_codec (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS default_compression_codec = 'T64'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_codec (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS default_compression_codec = 'DoubleDelta, LZ4'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_codec (d DateTime, x UInt32) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(FPC); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_codec (d DateTime, s String) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(GCD, LZ4); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_codec (d DateTime, x UInt32, f Float64) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_codec MODIFY SETTING default_compression_codec = 'FPC'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec MODIFY SETTING default_compression_codec = 'GCD, LZ4'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec MODIFY TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(ALP); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec MODIFY TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(T64, LZ4); -- { serverError BAD_ARGUMENTS }
-- Of several assignments the last one is in effect, so it is the one checked.
ALTER TABLE t_codec MODIFY SETTING default_compression_codec = 'LZ4', default_compression_codec = 'FPC'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec MODIFY SETTING default_compression_codec = 'FPC', default_compression_codec = 'LZ4';
SELECT create_table_query LIKE '%default_compression_codec = \'LZ4\'%' FROM system.tables WHERE database = currentDatabase() AND name = 't_codec';

-- The values of Dynamic and JSON get their data types at insert.
CREATE TABLE t_codec_dynamic (c Dynamic CODEC(T64, LZ4)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_codec_dynamic (c JSON CODEC(GCD, LZ4)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_codec_dynamic (c Tuple(a Dynamic, b UInt32) CODEC(DoubleDelta, LZ4)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
-- Stored as written, Delta takes the width from the type of each value.
CREATE TABLE t_codec_dynamic (c JSON(a UInt32) CODEC(Delta, LZ4)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec ADD COLUMN c Dynamic CODEC(T64, LZ4); -- { serverError BAD_ARGUMENTS }

-- A codec kept by `MODIFY COLUMN` to Dynamic or JSON is checked as well.
CREATE TABLE t_codec_retype (u UInt64 CODEC(T64, LZ4), v UInt64 CODEC(Delta, LZ4), s String CODEC(ZSTD(1))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_codec_retype VALUES (1, 2, '{"a": 3}');
SET mutations_sync = 2;
ALTER TABLE t_codec_retype MODIFY COLUMN u Dynamic; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec_retype MODIFY COLUMN v Dynamic;
ALTER TABLE t_codec_retype MODIFY COLUMN s JSON;
INSERT INTO t_codec_retype VALUES (4, 'x', '{"b": "y"}');
SELECT u, v, s FROM t_codec_retype ORDER BY u;
DROP TABLE t_codec_retype;
CREATE TABLE t_codec_retype (u UInt64 CODEC(T64, LZ4)) ENGINE = MergeTree ORDER BY tuple();
SET allow_suspicious_codecs = 1;
ALTER TABLE t_codec_retype MODIFY COLUMN u Dynamic;
SET allow_suspicious_codecs = 0;
DROP TABLE t_codec_retype;
SET mutations_sync = 0;
SET enable_subcolumn_codecs = 1;
CREATE TABLE t_codec_retype (p Tuple(j UInt64), CODEC p.j (T64, LZ4)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_codec_retype MODIFY COLUMN p Tuple(j Dynamic); -- { serverError BAD_ARGUMENTS }
DROP TABLE t_codec_retype;

-- The same when an earlier command of the same ALTER sets the codec, also when the type changes back.
CREATE TABLE t_codec_retype (a UInt8, d Dynamic) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_codec_retype ADD COLUMN c UInt64 CODEC(T64, LZ4), MODIFY COLUMN c Dynamic; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec_retype ADD COLUMN c UInt64 CODEC(T64, LZ4), MODIFY COLUMN c JSON; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec_retype MODIFY COLUMN d UInt64 CODEC(T64, LZ4), MODIFY COLUMN d Dynamic; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec_retype ADD COLUMN p Tuple(j UInt64), MODIFY COLUMN p.j CODEC(T64, LZ4), MODIFY COLUMN p Tuple(j Dynamic); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_codec_retype ADD COLUMN c UInt64 CODEC(Delta, LZ4), MODIFY COLUMN c Dynamic;
ALTER TABLE t_codec_retype ADD COLUMN e UInt64 CODEC(T64, LZ4), MODIFY COLUMN e String, MODIFY COLUMN e UInt64;
INSERT INTO t_codec_retype VALUES (1, 2, 3, 4);
SELECT a, d, c, e FROM t_codec_retype;
DROP TABLE t_codec_retype;
SET enable_subcolumn_codecs = 0;

-- The marks and primary key codecs compress the marks and the index as bytes, which FPC and ALP can do.
CREATE TABLE t_codec_bytes (s String) ENGINE = MergeTree ORDER BY s
SETTINGS compress_marks = 1, compress_primary_key = 1, marks_compression_codec = 'FPC, LZ4', primary_key_compression_codec = 'FPC';
ALTER TABLE t_codec_bytes MODIFY SETTING marks_compression_codec = 'ALP';
INSERT INTO t_codec_bytes SELECT toString(number) FROM numbers(1000);
SELECT count() FROM t_codec_bytes WHERE s = '42';
DROP TABLE t_codec_bytes;

-- Delta and Gorilla fix their width without a data type, and a Map has no data types decided at insert.
CREATE TABLE t_codec_width
(
    d DateTime,
    s String,
    c Dynamic CODEC(Delta, LZ4),
    j JSON(a UInt32) CODEC(Delta(4), LZ4),
    m Map(UInt32, UInt64) CODEC(T64, LZ4)
)
ENGINE = MergeTree ORDER BY tuple()
TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(Gorilla, LZ4)
SETTINGS default_compression_codec = 'Delta, LZ4';
INSERT INTO t_codec_width VALUES ('2000-01-01', 'a', 1, '{"a": 1, "b": "x"}', map(1, 2));
INSERT INTO t_codec_width VALUES ('2000-01-02', 'b', 'y', '{"a": 2, "c": [1, 2]}', map(3, 4));
OPTIMIZE TABLE t_codec_width FINAL;
SELECT count(), sum(j.a), sum(arraySum(mapValues(m))) FROM t_codec_width;
DROP TABLE t_codec_width;

-- `FirstApplicable` applies the codec only to the data types it supports.
ALTER TABLE t_codec MODIFY SETTING default_compression_codec = 'FirstApplicable(FPC, ZSTD(1))';
ALTER TABLE t_codec MODIFY TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(FirstApplicable(T64, ZSTD(1)));
ALTER TABLE t_codec ADD COLUMN c Dynamic CODEC(FirstApplicable(T64, ZSTD(1)));
INSERT INTO t_codec VALUES ('2000-01-01', 1, 0.5, 1);
INSERT INTO t_codec VALUES ('2000-01-02', 2, 1.5, 'x');
OPTIMIZE TABLE t_codec FINAL;
SELECT count(), sum(x), sum(f) FROM t_codec;
DROP TABLE t_codec;

-- `allow_suspicious_codecs` skips the check, and a table stored with such a codec loads without it.
SET allow_suspicious_codecs = 1;
CREATE TABLE t_codec (d DateTime, f Float64, c Dynamic CODEC(T64, LZ4)) ENGINE = MergeTree ORDER BY tuple()
TTL d + INTERVAL 1 SECOND RECOMPRESS CODEC(FPC)
SETTINGS default_compression_codec = 'FPC';
SET allow_suspicious_codecs = 0;
DETACH TABLE t_codec;
ATTACH TABLE t_codec;
SELECT count() FROM t_codec;
DROP TABLE t_codec;
