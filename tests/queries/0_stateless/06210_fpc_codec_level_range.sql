-- https://github.com/ClickHouse/ClickHouse/issues/142553
-- The level of codec `FPC` is 1 to 28. Before the fix it was narrowed to `UInt8`
-- before the range check, so `FPC(257)` was silently accepted and stored as `FPC(1)`.

DROP TABLE IF EXISTS t_fpc_level;

-- The boundaries just outside the valid range 1..28 are rejected.
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(0))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(29))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(18446744073709551615))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }

-- Levels whose low byte is in 1..28 were wrapped modulo 256 and accepted before the fix.
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(257))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(284))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(513))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(4294967297))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_fpc_level (x Float32 CODEC(FPC(257))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }

-- The boundary levels 1 and 28 stay accepted, and the stored codec keeps the given level.
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(1))) ENGINE = MergeTree ORDER BY tuple();
SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_fpc_level' AND name = 'x';

ALTER TABLE t_fpc_level MODIFY COLUMN x CODEC(FPC(268)); -- { serverError ILLEGAL_CODEC_PARAMETER }
ALTER TABLE t_fpc_level MODIFY COLUMN x CODEC(FPC(28));
SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_fpc_level' AND name = 'x';

-- The stored codec description is re-parsed when the table is attached; it must keep loading.
DETACH TABLE t_fpc_level;
ATTACH TABLE t_fpc_level;
SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_fpc_level' AND name = 'x';

-- A same-width Tuple resolves to the same codec on every substream, so its stored codec is
-- normalized too (like `fpc_tuple_same` in 04861_codec_hash_type_derived_params) and re-parsing
-- on attach passes the stricter check.
DROP TABLE IF EXISTS t_fpc_level_tuple;
CREATE TABLE t_fpc_level_tuple (t Tuple(Float32, Float32) CODEC(FPC(28))) ENGINE = MergeTree ORDER BY tuple();
DETACH TABLE t_fpc_level_tuple;
ATTACH TABLE t_fpc_level_tuple;
SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_fpc_level_tuple' AND name = 't';

DROP TABLE t_fpc_level_tuple;
DROP TABLE t_fpc_level;
