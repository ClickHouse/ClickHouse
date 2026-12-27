-- The experimental `SZ3` codec was removed. Its setting is obsolete, so queries and profiles that set it still work.
SET enable_sz3_codec = 1;
SET enable_subcolumn_codecs = 1;
SELECT is_obsolete FROM system.settings WHERE name = 'enable_sz3_codec';

CREATE TABLE t_sz3 (x Float64 CODEC(SZ3)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_CODEC }
CREATE TABLE t_sz3 (x Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_CODEC }
CREATE TABLE t_sz3 (x Float64, CODEC x (SZ3)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_CODEC }
CREATE TABLE t_sz3 (x Float64) ENGINE = MergeTree ORDER BY tuple() SETTINGS default_compression_codec = 'SZ3'; -- { serverError UNKNOWN_CODEC }
