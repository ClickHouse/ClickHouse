-- `T64` needs the column type to compress, so it is rejected where the codec is resolved without one.

DROP TABLE IF EXISTS t_t64_untyped;

CREATE TABLE t_t64_untyped (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS compress_marks = 1, marks_compression_codec = 'T64'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_t64_untyped (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS compress_marks = 1, marks_compression_codec = 'T64(\'bit\'), LZ4'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_t64_untyped (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS compress_primary_key = 1, primary_key_compression_codec = 'T64'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_t64_untyped (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS default_compression_codec = 'T64'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_t64_untyped (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY x TTL d + INTERVAL 1 YEAR RECOMPRESS CODEC(T64, LZ4); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_t64_untyped (x UInt64) ENGINE = MergeTree ORDER BY x;
ALTER TABLE t_t64_untyped MODIFY SETTING marks_compression_codec = 'T64'; -- { serverError BAD_ARGUMENTS }
DROP TABLE t_t64_untyped;

-- `FirstApplicable(T64, ZSTD(1))` skips `T64` where the type is unknown, and `T64` still works as a column codec.
CREATE TABLE t_t64_untyped (x UInt64 CODEC(T64, LZ4)) ENGINE = MergeTree ORDER BY x
SETTINGS compress_marks = 1, marks_compression_codec = 'FirstApplicable(T64, ZSTD(1))', compress_primary_key = 1, primary_key_compression_codec = 'FirstApplicable(T64, ZSTD(1))';
INSERT INTO t_t64_untyped SELECT number FROM numbers(1000);
SELECT sum(x) FROM t_t64_untyped;

DROP TABLE t_t64_untyped;
