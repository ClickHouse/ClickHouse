-- `Wallaby` needs the column type to compress, so it is rejected where the codec is resolved without one.

SET enable_wallaby_codec = 1;

DROP TABLE IF EXISTS t_wallaby_untyped;

CREATE TABLE t_wallaby_untyped (x UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS default_compression_codec = 'Wallaby'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_wallaby_untyped (x Float64) ENGINE = MergeTree ORDER BY tuple() SETTINGS marks_compression_codec = 'Wallaby'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_wallaby_untyped (x Float64) ENGINE = MergeTree ORDER BY x SETTINGS primary_key_compression_codec = 'Wallaby'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_wallaby_untyped (d DateTime, x Float64) ENGINE = MergeTree ORDER BY d TTL d + INTERVAL 1 YEAR RECOMPRESS CODEC(Wallaby); -- { serverError BAD_ARGUMENTS }

-- `FirstApplicable(Wallaby, ZSTD(1))` is the supported way to make `Wallaby` the default for float columns.
CREATE TABLE t_wallaby_untyped (x UInt64, f Float64) ENGINE = MergeTree ORDER BY tuple() SETTINGS default_compression_codec = 'FirstApplicable(Wallaby, ZSTD(1))';
INSERT INTO t_wallaby_untyped SELECT number, number / 10 FROM numbers(1000);
SELECT sum(x), round(sum(f), 3) FROM t_wallaby_untyped;

DROP TABLE t_wallaby_untyped;
