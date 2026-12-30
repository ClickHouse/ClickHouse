-- T64 needs the data type of the column to compress. Marks, the primary key, statistics and skip indexes are compressed
-- without one, so a new definition cannot use it as a marks, primary key, default or TTL recompression codec.

DROP TABLE IF EXISTS t_t64;
DROP TABLE IF EXISTS t_t64_stored;
DROP TABLE IF EXISTS t_t64_copy;

-- This setting does not allow it: every write would fail.
SET allow_suspicious_codecs = 1;

CREATE TABLE t_t64 (d Date, k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS marks_compression_codec = 'T64'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_t64 (d Date, k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS primary_key_compression_codec = 'Delta, T64'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_t64 (d Date, k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS marks_compression_codec = 'FirstApplicable(ALP, LZ4), T64'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_t64 (d Date, k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS default_compression_codec = 'T64, LZ4'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_t64 (d Date, k UInt64) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(T64, LZ4); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_t64 (d Date, k UInt64) ENGINE = MergeTree ORDER BY k;
ALTER TABLE t_t64 MODIFY SETTING marks_compression_codec = 'T64'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_t64 MODIFY SETTING primary_key_compression_codec = 'T64'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_t64 MODIFY SETTING default_compression_codec = 'T64'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_t64 MODIFY TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(T64, LZ4); -- { serverError BAD_ARGUMENTS }

-- DoubleDelta and GCD compress bytes without a data type, and FirstApplicable applies T64 only to the columns that support it.
ALTER TABLE t_t64 MODIFY SETTING compress_marks = 1, compress_primary_key = 1, marks_compression_codec = 'DoubleDelta, LZ4',
    primary_key_compression_codec = 'GCD', default_compression_codec = 'FirstApplicable(T64, ZSTD)';
INSERT INTO t_t64 SELECT '2100-01-01', number FROM numbers(10000);
SELECT count() FROM t_t64 WHERE k = 4242;
DROP TABLE t_t64;

-- A table that already stores it loads, and an ALTER of something else and an INSERT work.
SET allow_suspicious_ttl_expressions = 1;
CREATE TABLE t_t64_stored (d Date, k UInt64) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(T64, LZ4);
SET allow_suspicious_ttl_expressions = 0;
SET allow_suspicious_codecs = 0;
DETACH TABLE t_t64_stored;
ATTACH TABLE t_t64_stored;
ALTER TABLE t_t64_stored ADD COLUMN s String;
INSERT INTO t_t64_stored VALUES ('2100-01-01', 1, 'a');
SELECT count() FROM t_t64_stored;
-- A copy of it is a new definition.
CREATE TABLE t_t64_copy AS t_t64_stored; -- { serverError BAD_ARGUMENTS }
DROP TABLE t_t64_stored;
